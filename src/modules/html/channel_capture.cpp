#include "channel_capture.h"
#include "media_devices.h"

#include <core/consumer/output.h>
#include <core/frame/frame.h>
#include <core/video_channel.h>

#include <include/base/cef_callback.h>
#include <include/cef_parser.h>
#include <include/cef_shared_process_message_builder.h>
#include <include/wrapper/cef_closure_task.h>

#include <atomic>
#include <cstring>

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
    int    id;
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
    std::atomic<bool>                  video{false};
    std::atomic<bool>                  audio{false};
    std::atomic<int>                   pending{0};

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
        list->SetBool(1, args[1]->GetBoolValue());
        list->SetBool(2, args[2]->GetBoolValue());
        CefV8Context::GetCurrentContext()->GetFrame()->SendProcessMessage(PID_BROWSER, message);
        return true;
    }

    IMPLEMENT_REFCOUNTING(subscribe_handler);
};

} // namespace

channel_capture::channel_capture(const std::vector<spl::shared_ptr<core::video_channel>>& channels, bool allow_remote)
    : allow_remote_(allow_remote)
{
    for (const auto& channel : channels)
        channels_.emplace(channel->index(), std::weak_ptr<core::video_channel>(channel));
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

    const bool video = args->GetBool(1);
    const bool audio = args->GetBool(2);
    if (!video && !audio) {
        subscriptions_.erase(index);
        return true;
    }
    if (existing != subscriptions_.end()) {
        existing->second->video = video;
        existing->second->audio = audio;
        return true;
    }

    auto it = channels_.find(index);
    if (it == channels_.end())
        return true;
    auto channel = it->second.lock();
    if (!channel)
        return true;

    auto sub        = std::make_shared<subscription>();
    sub->id         = ++next_id_;
    sub->video      = video;
    sub->audio      = audio;
    sub->connection = channel->output().subscribe([frame, index, weak = std::weak_ptr(sub), timestamp = 0.0](
                                                      const core::const_frame&       source,
                                                      const core::video_format_desc& format) mutable {
        auto sub = weak.lock();
        if (!sub || !source)
            return;

        // Advance even when dropping frames. Both fields arrive in one tick.
        const bool   video = sub->video;
        frame_header header{index,
                            sub->id,
                            video ? format.width : 0,
                            video ? format.height : 0,
                            sub->audio ? format.audio_sample_rate : 0,
                            format.square_width,
                            timestamp};
        timestamp += 1000000.0 / format.fps;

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
