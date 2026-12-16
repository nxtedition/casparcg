#pragma once

#include <common/memory.h>
#include <core/fwd.h>

#include <include/cef_frame.h>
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
    int                                               next_id_ = 0;
    const bool                                        allow_remote_;

  public:
    explicit channel_capture(const std::vector<spl::shared_ptr<core::video_channel>>& channels, bool allow_remote);
    CefRefPtr<CefDictionaryValue> extra_info() const;
    bool                          on_message(CefRefPtr<CefFrame> frame, CefRefPtr<CefProcessMessage> message);
    void                          clear() { subscriptions_.clear(); }
};

// Renderer process. Keep the delivery function private to the main V8 context.
struct media_devices
{
    CefRefPtr<CefListValue> channels;
    CefRefPtr<CefV8Value>   deliver;
    bool                    allow_remote = false;

    void install(CefRefPtr<CefV8Context> context);
    bool on_message(CefRefPtr<CefFrame> frame, CefRefPtr<CefProcessMessage> message);
};

} // namespace caspar::html
