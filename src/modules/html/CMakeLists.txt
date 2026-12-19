cmake_minimum_required (VERSION 3.28)
project (html)

set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS media_devices.js)
file(READ "${CMAKE_CURRENT_SOURCE_DIR}/media_devices.js" MEDIA_DEVICES_JS)
configure_file(media_devices.h.in media_devices.h @ONLY)

set(SOURCES
		producer/html_cg_proxy.cpp
		producer/html_cg_proxy.h
		producer/html_producer.cpp
		producer/html_producer.h

		channel_capture.cpp
		channel_capture.h
		html.cpp
		html.h
		util.h
)

casparcg_add_module_project(html
	SOURCES ${SOURCES}
	INIT_FUNCTION "html::init"
	UNINIT_FUNCTION "html::uninit"
	CLI_INTERCEPTOR "html::intercept_command_line"
)
target_link_libraries(html PRIVATE ffmpeg CEF::CEF)

# The shared video stream API is experimental and only available in some CEF builds.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND ENABLE_VULKAN AND USE_SYSTEM_CEF)
    include(CheckCXXSourceCompiles)
    include(CMakePushCheckState)
    cmake_push_check_state(RESET)
    set(CMAKE_REQUIRED_FLAGS "-std=c++20")
    set(CMAKE_REQUIRED_INCLUDES "${CEF_INCLUDE_PATH}")
    unset(CEF_HAS_SHARED_VIDEO_STREAM CACHE)
    check_cxx_source_compiles("
        #include <include/cef_frame.h>
        static_assert(requires(CefFrame& frame, CefSharedVideoStream& stream,
                               const CefSharedVideoStreamSettings& settings) {
            frame.CreateSharedVideoStream(settings);
            stream.Close();
            CEF_SHARED_VIDEO_SUBMIT_STREAM_BACKPRESSURE;
            CEF_SHARED_VIDEO_SUBMIT_BROWSER_BACKPRESSURE;
        });
        int main() {}
    " CEF_HAS_SHARED_VIDEO_STREAM)
    cmake_pop_check_state()
    if(CEF_HAS_SHARED_VIDEO_STREAM)
        target_compile_definitions(html PRIVATE CASPAR_CEF_SHARED_VIDEO_STREAM)
    endif()
endif()

target_include_directories(html PRIVATE
    ..
    ${CMAKE_CURRENT_BINARY_DIR}
	${FFMPEG_INCLUDE_PATH}
)

set_target_properties(html PROPERTIES FOLDER modules)
source_group(sources\\producer producer/*)
source_group(sources ./*)
