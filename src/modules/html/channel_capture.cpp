#include "channel_capture.h"
#include "media_devices.h"

#include <common/log.h>
#include <core/consumer/output.h>
#include <core/frame/frame.h>
#include <core/frame/frame_factory.h>
#include <core/producer/stage.h>
#include <core/video_channel.h>

#include <boost/config.hpp>

#include <include/base/cef_callback.h>
#include <include/cef_parser.h>
#include <include/cef_shared_process_message_builder.h>
#include <include/wrapper/cef_closure_task.h>

#include <array>
#include <atomic>
#include <chrono>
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

// Keep the BGRA64LE conversion outside the exception handling in the worker.
// GCC can then vectorize the loop even with -fnon-call-exceptions.
BOOST_NOINLINE void copy_high_bytes(uint8_t* dst, const uint8_t* src, size_t count)
{
    for (size_t i = 0; i < count; ++i)
        dst[i] = src[2 * i + 1];
}

// Shared memory layout: header, optional packed BGRA8, optional interleaved stereo S32.
struct frame_header
{
    int    channel;
    int    id; // Browser subscription for shared-memory acknowledgements.
    int    sequence;
    int    video_id; // Renderer stream for this set of video tracks, or zero for audio only.
    int    width;
    int    height;
    int    sample_rate;
    int    display_width;
    double timestamp;
    double fps;
};

} // namespace

struct channel_capture::subscription
{
    boost::signals2::scoped_connection connection;
    int                                id;
    std::atomic<int>                   video_id{0};
    std::atomic<bool>                  audio{false};

    // Only the channel thread reserves slots. A queued copy cannot expire.
    // The UI thread publishes the deadline before the positive sequence number.
    struct slot
    {
        std::atomic<int>                      sequence{0}; // zero = free, -1 = queued, positive = awaiting ACK
        std::chrono::steady_clock::time_point deadline;

        bool reserve()
        {
            const int current = sequence;
            if (current < 0 || (current > 0 && std::chrono::steady_clock::now() < deadline))
                return false;
            sequence = -1;
            return true;
        }
    };
    std::array<slot, 2> pending;
    int                 next_sequence = 0;
    double              last_fps      = 0.0;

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

    static CefRefPtr<CefProcessMessage>
    build_frame(const frame_header& header, int channels, const core::const_frame& frame)
    {
        const size_t video_size = size_t(header.width) * header.height * 4;
        const auto&  audio      = frame.audio_data();
        const auto   samples    = header.sample_rate && channels >= 2 ? audio.size() / channels : 0;
        auto builder = CefSharedProcessMessageBuilder::Create(frame_message, sizeof(header) + video_size + samples * 8);
        if (!builder || !builder->IsValid())
            return nullptr;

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
                copy_high_bytes(data, image.data(), video_size);
            }
        }
        auto stereo = reinterpret_cast<int32_t*>(data + video_size);
        for (size_t i = 0; i < samples; ++i) {
            stereo[2 * i]     = audio.data()[channels * i];
            stereo[2 * i + 1] = audio.data()[channels * i + 1];
        }
        return builder->Build();
    }

    static void send_frame(CefRefPtr<CefFrame>          target,
                           std::weak_ptr<subscription>  weak,
                           size_t                       index,
                           int                          sequence,
                           CefRefPtr<CefProcessMessage> message)
    {
        // Check the subscription on the UI thread after the copy. A navigation
        // or unsubscribe may have invalidated it while the worker was running.
        auto sub = weak.lock();
        if (!sub || !sub->connection.connected())
            return;
        auto& pending    = sub->pending[index];
        pending.deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        pending.sequence = sequence;
        target->SendProcessMessage(PID_RENDERER, message);
    }

    static void prepare_frame(CefRefPtr<CefFrame>         target,
                              std::weak_ptr<subscription> weak,
                              size_t                      index,
                              frame_header                header,
                              int                         channels,
                              core::const_frame           frame)
    {
        auto sub = weak.lock();
        if (!sub)
            return;
        try {
            auto message = build_frame(header, channels, frame);
            if (message &&
                CefPostTask(TID_UI,
                            base::BindOnce(
                                &subscription::send_frame, target, weak, index, header.sequence, std::move(message))))
                return;
        } catch (...) {
            CASPAR_LOG_CURRENT_EXCEPTION();
        }
        sub->pending[index].sequence = 0;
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
    worker_ = nullptr;
}

CefRefPtr<CefDictionaryValue> channel_capture::extra_info() const
{
    auto info = CefDictionaryValue::Create();
    auto list = CefListValue::Create();
    for (const auto& [index, weak] : channels_) {
        if (auto channel = weak.lock()) {
            const auto format = channel->stage()->video_format_desc();
            // Seed getSettings() before the first frame arrives.
            auto entry = CefListValue::Create();
            entry->SetDouble(0, index);
            entry->SetDouble(1, format.square_width);
            entry->SetDouble(2, format.height);
            entry->SetDouble(3, format.fps);
            entry->SetDouble(4, format.audio_sample_rate);
            list->SetList(list->GetSize(), entry);
        }
    }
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
    if (!args || args->GetSize() != 3)
        return true;

    const int index    = args->GetInt(0);
    auto      existing = subscriptions_.find(index);
    if (name == ack_message) {
        // A late or duplicate ACK cannot release a replacement frame.
        const int sequence = args->GetInt(2);
        if (existing != subscriptions_.end() && existing->second->id == args->GetInt(1) && sequence > 0) {
            for (auto& pending : existing->second->pending) {
                int expected = sequence;
                if (pending.sequence.compare_exchange_strong(expected, 0))
                    break;
            }
        }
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
        if (subscriptions_.empty())
            worker_ = nullptr;
        return true;
    }
    auto it = channels_.find(index);
    if (it == channels_.end())
        return true;
    auto channel = it->second.lock();
    if (!channel)
        return true;

    if (!worker_)
        worker_ = CefThread::CreateThread("CasparCG capture");
    if (!worker_)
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

    auto worker     = worker_->GetTaskRunner();
    sub->id         = ++next_id_;
    sub->connection = channel->output().subscribe([frame, index, weak = std::weak_ptr(sub), worker, timestamp = 0.0](
                                                      const core::const_frame&       source,
                                                      const core::video_format_desc& format) mutable {
        auto sub = weak.lock();
        if (!sub || !source)
            return;

        // Advance even when dropping frames. Both fields arrive in one tick.
        const int    video_id = sub->video_id;
        frame_header header{index,
                            sub->id,
                            0,
                            video_id,
                            video_id ? format.width : 0,
                            video_id ? format.height : 0,
                            sub->audio ? format.audio_sample_rate : 0,
                            format.square_width,
                            timestamp,
                            format.fps};
        timestamp += 1000000.0 / format.fps;

#ifdef CASPAR_CEF_SHARED_VIDEO_STREAM
        if (auto buffer = source.dma_buf(); video_id && sub->gpu_id == video_id && buffer) {
            if (sub->queued < 2) {
                ++sub->queued;
                if (!CefPostTask(TID_UI, base::BindOnce(&subscription::send_gpu, weak, header, std::move(buffer))))
                    --sub->queued;
            }
            // Send audio independently of GPU backpressure. Video-only tracks
            // need just the header when the nominal frame rate changes.
            if (!header.sample_rate && sub->last_fps == format.fps)
                return;
            header.width = header.height = 0;
        }
#endif
        // Bound queued work and unacknowledged IPC together. Never wait for CEF on the channel thread.
        for (size_t i = 0; i < sub->pending.size(); ++i) {
            if (!sub->pending[i].reserve())
                continue;
            if (sub->next_sequence == std::numeric_limits<int>::max())
                sub->next_sequence = 0;
            header.sequence = ++sub->next_sequence;
            auto task       = CefCreateClosureTask(
                base::BindOnce(&subscription::prepare_frame, frame, weak, i, header, format.audio_channels, source));
            if (!worker->PostTask(task))
                sub->pending[i].sequence = 0;
            else
                sub->last_fps = format.fps;
            break;
        }
    });
    subscriptions_.emplace(index, std::move(sub));
    return true;
}

void media_devices::install(CefRefPtr<CefV8Context> context)
{
    active_context = nullptr;
    deliver        = nullptr;
    if (!channels || !channels->GetSize() || (!allow_remote && !local_template(context->GetFrame())))
        return;

    active_context = context;
    auto inputs    = CefV8Value::CreateArray(static_cast<int>(channels->GetSize()));
    for (size_t i = 0; i < channels->GetSize(); ++i) {
        auto entry = channels->GetList(i);
        auto input = CefV8Value::CreateArray(static_cast<int>(entry->GetSize()));
        for (size_t j = 0; j < entry->GetSize(); ++j)
            input->SetValue(static_cast<int>(j), CefV8Value::CreateDouble(entry->GetDouble(j)));
        inputs->SetValue(static_cast<int>(i), input);
    }

    CefRefPtr<CefV8Value>     init;
    CefRefPtr<CefV8Exception> exception;
    if (context->Eval(media_devices_script, "casparcg/media_devices.js", 1, init, exception)) {
        auto subscribe = CefV8Value::CreateFunction("subscribe", new subscribe_handler);
        deliver        = init->ExecuteFunction(nullptr, {inputs, subscribe});
    }
}

bool media_devices::can_deliver(const CefRefPtr<CefV8Context>& context) const
{
    return context && active_context && context->IsSame(active_context) && deliver && deliver->IsValid() &&
           deliver->IsFunction();
}

#ifdef CASPAR_CEF_SHARED_VIDEO_STREAM
bool media_devices::on_shared_video_frame(CefRefPtr<CefV8Context> context,
                                          uint64_t                stream_id,
                                          CefRefPtr<CefV8Value>   value)
{
    // Only IDs originating from the renderer's signed integer subscription message are valid.
    if (!stream_id || stream_id > std::numeric_limits<int>::max())
        return false;
    if (!can_deliver(context))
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
    if (can_deliver(context) && context->Enter()) {
        deliver->ExecuteFunction(
            nullptr,
            {CefV8Value::CreateInt(header.channel),
             CefV8Value::CreateInt(header.video_id),
             CefV8Value::CreateDouble(header.timestamp),
             CefV8Value::CreateInt(header.width),
             CefV8Value::CreateInt(header.height),
             CefV8Value::CreateInt(header.display_width),
             CefV8Value::CreateInt(header.sample_rate),
             CefV8Value::CreateDouble(header.fps),
             video_size ? CefV8Value::CreateArrayBufferWithCopy(data, video_size) : CefV8Value::CreateNull(),
             audio_size ? CefV8Value::CreateArrayBufferWithCopy(data + video_size, audio_size)
                        : CefV8Value::CreateNull()});
        context->Exit();
    }

    auto ack = CefProcessMessage::Create(ack_message);
    ack->GetArgumentList()->SetInt(0, header.channel);
    ack->GetArgumentList()->SetInt(1, header.id);
    ack->GetArgumentList()->SetInt(2, header.sequence);
    frame->SendProcessMessage(PID_BROWSER, ack);
    return true;
}

} // namespace caspar::html
