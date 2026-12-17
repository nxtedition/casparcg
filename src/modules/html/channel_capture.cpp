#include "channel_capture.h"
#include "media_devices.h"

#include <common/log.h>
#include <core/consumer/output.h>
#include <core/frame/frame.h>
#include <core/frame/frame_factory.h>
#include <core/video_channel.h>

#include <include/base/cef_callback.h>
#include <include/cef_parser.h>
#include <include/cef_shared_process_message_builder.h>
#include <include/wrapper/cef_closure_task.h>

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <limits>

namespace caspar::html {
namespace {

constexpr char subscribe_message[] = "CasparCGSubscribe";
constexpr char frame_message[]     = "CasparCGFrame";
constexpr char ack_message[]       = "CasparCGFrameAck";

// Check the committed document on every navigation, including redirects.
bool local_template(CefRefPtr<CefFrame> frame)
{
    CefURLParts parts;
    if (!CefParseURL(frame->GetURL(), parts))
        return false;
    const auto scheme = CefString(&parts.scheme).ToString();
    const auto host   = CefString(&parts.host).ToString();
    return scheme == "file" ||
           ((scheme == "http" || scheme == "https") && (host == "localhost" || host == "127.0.0.1" || host == "[::1]"));
}

// Shared memory layout: header, optional packed BGRA8, optional interleaved stereo S32.
struct frame_header
{
    int    channel;
    int    id;       // Browser subscription for shared-memory acknowledgements.
    int    video_id; // Renderer stream for this set of video tracks, or zero for audio only.
    int    width;
    int    height;
    int    sample_rate;
    int    display_width;
    double timestamp;
};

} // namespace

struct channel_capture::subscription
{
    boost::signals2::scoped_connection connection;
    int                                id;
    std::atomic<int>                   video_id{0};
    std::atomic<bool>                  audio{false};
    std::atomic<int>                   pending{0};

#ifdef CASPAR_CEF_SHARED_VIDEO_STREAM
    // The stream and export lease belong to the browser UI thread.
    CefRefPtr<CefSharedVideoStream> stream;
    std::shared_ptr<void>           lease;
    std::atomic<int>                gpu_id{0};
    std::atomic<int>                queued{0};
    uint64_t                        next_frame_id = 0;

    void close_stream()
    {
        gpu_id = 0;
        if (stream)
            stream->Close();
        stream = nullptr;
        lease.reset();
    }

    void fallback()
    {
        CASPAR_LOG(warning) << L"[html] GPU channel import unavailable, switching to CPU capture";
        close_stream();
    }

    struct completion : CefSharedVideoFrameCallback
    {
        std::weak_ptr<subscription>    owner;
        int                            video_id;
        std::shared_ptr<core::dma_buf> buffer;

        completion(std::weak_ptr<subscription> owner, int video_id, std::shared_ptr<core::dma_buf> buffer)
            : owner(std::move(owner))
            , video_id(video_id)
            , buffer(std::move(buffer))
        {
        }

        void OnComplete(cef_shared_video_frame_status_t status, bool safe_to_reuse) override
        {
            if (!safe_to_reuse)
                buffer->reusable = false;
            buffer.reset();

            // A closed stream may still complete after a new track has started.
            auto sub = owner.lock();
            if (!sub || sub->gpu_id != video_id)
                return;
            if (status == CEF_SHARED_VIDEO_DOCUMENT_LOST)
                sub->stop();
            else if (status == CEF_SHARED_VIDEO_IMPORT_FAILED || status == CEF_SHARED_VIDEO_UNHANDLED)
                sub->fallback();
            // CEF_SHARED_VIDEO_FAILED can occur for individual retained frames
            // when a video element detaches. Retire unsafe buffers, keep streaming.
        }

        IMPLEMENT_REFCOUNTING(completion);
    };

    static void send_gpu(std::weak_ptr<subscription> weak, frame_header header, std::shared_ptr<core::dma_buf> buffer)
    {
        auto sub = weak.lock();
        if (!sub)
            return;
        --sub->queued;
        if (sub->gpu_id != header.video_id)
            return;

        CefSharedVideoFrameDescriptor desc;
        desc.dma_buf_fd       = buffer->fd;
        desc.acquire_fence_fd = -1; // The mixer has waited for Vulkan to finish writing.
        desc.offset           = buffer->offset;
        desc.stride           = buffer->stride;
        desc.allocation_size  = buffer->allocation_size;
        desc.modifier         = buffer->modifier;
        desc.width            = header.width;
        desc.height           = header.height;
        desc.format           = CEF_SHARED_VIDEO_FORMAT_BGRA8;
        desc.color_space      = CEF_SHARED_VIDEO_COLOR_SPACE_SRGB;
        desc.frame_id         = ++sub->next_frame_id;
        desc.timestamp_us     = static_cast<int64_t>(header.timestamp);

        switch (sub->stream->SendFrame(desc, new completion(weak, header.video_id, std::move(buffer)))) {
            case CEF_SHARED_VIDEO_SUBMIT_ACCEPTED:
                return;
            case CEF_SHARED_VIDEO_SUBMIT_STREAM_BACKPRESSURE:
            case CEF_SHARED_VIDEO_SUBMIT_BROWSER_BACKPRESSURE:
                // Drop on backpressure and try the next live frame.
                return;
            case CEF_SHARED_VIDEO_SUBMIT_STREAM_CLOSED:
            case CEF_SHARED_VIDEO_SUBMIT_DOCUMENT_LOST:
                sub->stop();
                return;
            default:
                sub->fallback();
        }
    }
#endif

    void stop()
    {
        connection.disconnect();
#ifdef CASPAR_CEF_SHARED_VIDEO_STREAM
        close_stream();
#endif
    }

    static void send_frame(CefRefPtr<CefFrame>         target,
                           std::weak_ptr<subscription> weak,
                           frame_header                header,
                           int                         channels,
                           core::const_frame           frame)
    {
        auto sub = weak.lock();
        if (!sub)
            return;

        const size_t video_size = size_t(header.width) * header.height * 4;
        const auto&  audio      = frame.audio_data();
        const auto   samples    = header.sample_rate && channels >= 2 ? audio.size() / channels : 0;
        auto builder = CefSharedProcessMessageBuilder::Create(frame_message, sizeof(header) + video_size + samples * 8);
        if (!builder || !builder->IsValid()) {
            --sub->pending;
            return;
        }

        auto data = static_cast<uint8_t*>(builder->Memory());
        std::memcpy(data, &header, sizeof(header));
        data += sizeof(header);
        if (video_size) {
            const auto& image      = frame.image_data(0);
            const bool  high_depth = frame.pixel_format_desc().planes[0].depth != common::bit_depth::bit8;
            if (image.size() < video_size * (high_depth ? 2 : 1)) {
                // The mixer's empty frame can have only one byte per component even in high-depth mode.
                std::memset(data, 0, video_size);
            } else if (!high_depth) {
                std::memcpy(data, image.data(), video_size);
            } else {
                // The high-depth mixer outputs BGRA64LE.
                for (size_t i = 0; i < video_size; ++i)
                    data[i] = image.data()[2 * i + 1];
            }
        }
        auto stereo = reinterpret_cast<int32_t*>(data + video_size);
        for (size_t i = 0; i < samples; ++i) {
            stereo[2 * i]     = audio.data()[channels * i];
            stereo[2 * i + 1] = audio.data()[channels * i + 1];
        }
        target->SendProcessMessage(PID_RENDERER, builder->Build());
    }
};

namespace {
class subscribe_handler : public CefV8Handler
{
  public:
    bool Execute(const CefString&,
                 CefRefPtr<CefV8Value>,
                 const CefV8ValueList& args,
                 CefRefPtr<CefV8Value>&,
                 CefString&) override
    {
        auto message = CefProcessMessage::Create(subscribe_message);
        auto list    = message->GetArgumentList();
        list->SetInt(0, args[0]->GetIntValue());
        list->SetInt(1, args[1]->GetIntValue());
        list->SetBool(2, args[2]->GetBoolValue());
        CefV8Context::GetCurrentContext()->GetFrame()->SendProcessMessage(PID_BROWSER, message);
        return true;
    }

    IMPLEMENT_REFCOUNTING(subscribe_handler);
};

} // namespace

channel_capture::channel_capture(const std::vector<spl::shared_ptr<core::video_channel>>& channels,
                                 bool                                                     allow_remote,
                                 bool                                                     gpu_enabled)
    : allow_remote_(allow_remote)
    , gpu_enabled_(gpu_enabled)
{
    for (const auto& channel : channels)
        channels_.emplace(channel->index(), std::weak_ptr<core::video_channel>(channel));
}

void channel_capture::clear()
{
    // A worker can briefly retain a subscription after navigation. Invalidate
    // queued submissions before the frame can target a different document.
    for (auto& [index, sub] : subscriptions_)
        sub->stop();
    subscriptions_.clear();
}

CefRefPtr<CefDictionaryValue> channel_capture::extra_info() const
{
    auto info = CefDictionaryValue::Create();
    auto list = CefListValue::Create();
    for (const auto& [index, channel] : channels_)
        list->SetInt(list->GetSize(), index);
    info->SetList("channels", list);
    info->SetBool("allowRemoteCapture", allow_remote_);
    return info;
}

bool channel_capture::on_message(CefRefPtr<CefFrame> frame, CefRefPtr<CefProcessMessage> message)
{
    const auto name = message->GetName();
    if (name != subscribe_message && name != ack_message)
        return false;

    const auto args = message->GetArgumentList();
    if (!args || args->GetSize() != (name == ack_message ? 2 : 3))
        return true;

    const int index    = args->GetInt(0);
    auto      existing = subscriptions_.find(index);
    if (name == ack_message) {
        // A late acknowledgement must not give a new stream extra capacity.
        if (existing != subscriptions_.end() && existing->second->id == args->GetInt(1) &&
            existing->second->pending > 0)
            --existing->second->pending;
        return true;
    }

    if (!allow_remote_ && !local_template(frame))
        return true;

    const int  video_id = args->GetInt(1);
    const bool audio    = args->GetBool(2);
    if (!video_id && !audio) {
        if (existing != subscriptions_.end())
            existing->second->stop();
        subscriptions_.erase(index);
        return true;
    }
    auto it = channels_.find(index);
    if (it == channels_.end())
        return true;
    auto channel = it->second.lock();
    if (!channel)
        return true;

    auto sub   = existing == subscriptions_.end() ? std::make_shared<subscription>() : existing->second;
    sub->audio = audio;
#ifdef CASPAR_CEF_SHARED_VIDEO_STREAM
    if (sub->video_id != video_id) {
        sub->close_stream();
        if (gpu_enabled_ && video_id && (getenv("DISPLAY") || getenv("WAYLAND_DISPLAY"))) {
            sub->lease = channel->frame_factory()->request_dma_buf();
            if (sub->lease) {
                CefSharedVideoStreamSettings settings;
                settings.stream_id = video_id;
                sub->stream        = frame->CreateSharedVideoStream(settings);
                if (sub->stream)
                    sub->gpu_id = video_id;
                else
                    sub->fallback();
            }
        }
    }
#endif
    sub->video_id = video_id;
    if (existing != subscriptions_.end())
        return true;

    sub->id         = ++next_id_;
    sub->connection = channel->output().subscribe([frame, index, weak = std::weak_ptr(sub), timestamp = 0.0](
                                                      const core::const_frame&       source,
                                                      const core::video_format_desc& format) mutable {
        auto sub = weak.lock();
        if (!sub || !source)
            return;

        // Advance even when dropping frames. Both fields arrive in one tick.
        const int    video_id = sub->video_id;
        frame_header header{index,
                            sub->id,
                            video_id,
                            video_id ? format.width : 0,
                            video_id ? format.height : 0,
                            sub->audio ? format.audio_sample_rate : 0,
                            format.square_width,
                            timestamp};
        timestamp += 1000000.0 / format.fps;

#ifdef CASPAR_CEF_SHARED_VIDEO_STREAM
        if (auto buffer = source.dma_buf(); video_id && sub->gpu_id == video_id && buffer) {
            if (sub->queued < 2) {
                ++sub->queued;
                if (!CefPostTask(TID_UI, base::BindOnce(&subscription::send_gpu, weak, header, std::move(buffer))))
                    --sub->queued;
            }
            // Audio stays on the independent shared-memory path, even if
            // CEF applies video backpressure.
            if (!header.sample_rate)
                return;
            header.width = header.height = 0;
        }
#endif
        // Bound queued work and unacknowledged IPC together. Never wait for CEF on the channel thread.
        if (sub->pending >= 2)
            return;
        ++sub->pending;
        if (!CefPostTask(TID_FILE_USER_VISIBLE,
                         base::BindOnce(&subscription::send_frame, frame, weak, header, format.audio_channels, source)))
            --sub->pending;
    });
    subscriptions_.emplace(index, std::move(sub));
    return true;
}

void media_devices::install(CefRefPtr<CefV8Context> context)
{
    if (!channels || !channels->GetSize() || (!allow_remote && !local_template(context->GetFrame())))
        return;

    auto indices = CefV8Value::CreateArray(static_cast<int>(channels->GetSize()));
    for (size_t i = 0; i < channels->GetSize(); ++i)
        indices->SetValue(static_cast<int>(i), CefV8Value::CreateInt(channels->GetInt(i)));

    CefRefPtr<CefV8Value>     init;
    CefRefPtr<CefV8Exception> exception;
    if (context->Eval(media_devices_script, "casparcg/media_devices.js", 1, init, exception)) {
        auto subscribe = CefV8Value::CreateFunction("subscribe", new subscribe_handler);
        deliver        = init->ExecuteFunction(nullptr, {indices, subscribe});
    }
}

#ifdef CASPAR_CEF_SHARED_VIDEO_STREAM
bool media_devices::on_shared_video_frame(CefRefPtr<CefV8Context> context,
                                          uint64_t                stream_id,
                                          CefRefPtr<CefV8Value>   value)
{
    // Only IDs originating from the renderer's signed integer subscription message are valid.
    if (!stream_id || stream_id > std::numeric_limits<int>::max())
        return false;
    if (!deliver || !deliver->IsValid() || !deliver->IsFunction())
        return false;
    auto shared = deliver->GetValue("shared");
    if (!shared || !shared->IsFunction())
        return false;
    auto result = shared->ExecuteFunctionWithContext(
        context, nullptr, {CefV8Value::CreateInt(static_cast<int>(stream_id)), value});
    return result && result->IsBool() && result->GetBoolValue();
}
#endif

bool media_devices::on_message(CefRefPtr<CefFrame> frame, CefRefPtr<CefProcessMessage> message)
{
    if (message->GetName() != frame_message)
        return false;

    auto region = message->GetSharedMemoryRegion();
    if (!region || region->Size() < sizeof(frame_header))
        return true;

    frame_header header;
    auto         data = static_cast<uint8_t*>(region->Memory());
    std::memcpy(&header, data, sizeof(header));
    data += sizeof(header);
    const auto video_size = size_t(header.width) * header.height * 4;
    if (video_size > region->Size() - sizeof(header))
        return true;
    const auto audio_size = region->Size() - sizeof(header) - video_size;

    auto context = frame->GetV8Context();
    if (deliver && deliver->IsValid() && deliver->IsFunction() && context && context->Enter()) {
        deliver->ExecuteFunction(
            nullptr,
            {CefV8Value::CreateInt(header.channel),
             CefV8Value::CreateInt(header.video_id),
             CefV8Value::CreateDouble(header.timestamp),
             CefV8Value::CreateInt(header.width),
             CefV8Value::CreateInt(header.height),
             CefV8Value::CreateInt(header.display_width),
             CefV8Value::CreateInt(header.sample_rate),
             video_size ? CefV8Value::CreateArrayBufferWithCopy(data, video_size) : CefV8Value::CreateNull(),
             audio_size ? CefV8Value::CreateArrayBufferWithCopy(data + video_size, audio_size)
                        : CefV8Value::CreateNull()});
        context->Exit();
    }

    auto ack = CefProcessMessage::Create(ack_message);
    ack->GetArgumentList()->SetInt(0, header.channel);
    ack->GetArgumentList()->SetInt(1, header.id);
    frame->SendProcessMessage(PID_BROWSER, ack);
    return true;
}

} // namespace caspar::html
