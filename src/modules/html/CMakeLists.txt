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

target_include_directories(html PRIVATE
    ..
    ${CMAKE_CURRENT_BINARY_DIR}
	${FFMPEG_INCLUDE_PATH}
)

set_target_properties(html PROPERTIES FOLDER modules)
source_group(sources\\producer producer/*)
source_group(sources ./*)
