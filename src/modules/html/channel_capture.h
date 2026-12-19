#pragma once

#include <common/memory.h>
#include <core/fwd.h>

#include <include/cef_frame.h>
#include <include/cef_thread.h>
#include <include/cef_v8.h>

#include <map>
#include <vector>

namespace caspar::html {

// Browser process. The producer may itself be on a captured channel.
class channel_capture
{
    struct subscription;
    std::map<int, std::weak_ptr<core::video_channel>> channels_;
    std::map<int, std::shared_ptr<subscription>>      subscriptions_;
    CefRefPtr<CefThread>                              worker_;
    int                                               next_id_ = 0;
    const bool                                        allow_remote_;
    const bool                                        gpu_enabled_;

  public:
    explicit channel_capture(const std::vector<spl::shared_ptr<core::video_channel>>& channels,
                             bool                                                     allow_remote,
                             bool                                                     gpu_enabled = false);
    CefRefPtr<CefDictionaryValue> extra_info() const;
    bool                          on_message(CefRefPtr<CefFrame> frame, CefRefPtr<CefProcessMessage> message);
    void                          clear();
};

// Renderer process. Keep the delivery function private to the main V8 context.
struct media_devices
{
    CefRefPtr<CefBrowser>   owner;
    CefRefPtr<CefV8Context> active_context;
    CefRefPtr<CefListValue> channels;
    CefRefPtr<CefV8Value>   deliver;
    bool                    allow_remote = false;

    bool can_deliver(const CefRefPtr<CefV8Context>& context) const;
    void install(CefRefPtr<CefV8Context> context);
    bool on_message(CefRefPtr<CefFrame> frame, CefRefPtr<CefProcessMessage> message);
#ifdef CASPAR_CEF_SHARED_VIDEO_STREAM
    bool on_shared_video_frame(CefRefPtr<CefV8Context> context, uint64_t stream_id, CefRefPtr<CefV8Value> value);
#endif
};

} // namespace caspar::html
