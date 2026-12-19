CasparCG Server
===============

Thank you for your interest in CasparCG Server, a professional software used to
play out and record professional graphics, audio and video to multiple outputs.
CasparCG Server has been in 24/7 broadcast production since 2006.

The CasparCG Server works on Windows and Linux.

System Requirements
-------------------

- A graphics card (GPU) capable of OpenGL 4.5 is required.
- An Nvidia GPU is recommended, but other GPU's will likely work fine.
- Intel and AMD CPU's have been tested and are known to work
- PCIE bandwidth is important between your GPU and CPU, as well as Decklink and CPU. Avoid chipset lanes when possible.

### Windows

 - Windows 11 is recommended
 - Windows 10 is supported as best effort

### Linux

 - Ubuntu 24.04 is recommended
 - Other distributions and releases will work but you will need to compile it yourself and have not been tested

Getting Started
---------------

1. Download a release from (http://casparcg.com/downloads).
   Alternatively, newer testing versions can be downloaded from (http://builds.casparcg.com) or [built from source](BUILDING.md)

2. Install any optional non-GPL modules
    - Flash template support (Windows only):

    1. Uninstall any previous version of the Adobe Flash Player using this file:
        (http://download.macromedia.com/get/flashplayer/current/support/uninstall_flash_player.exe)

    2. Download and unpack
        (http://download.macromedia.com/pub/flashplayer/installers/archive/fp_11.8.800.94_archive.zip)

    3. Install Adobe Flash Player 11.8.800.94 from the unpacked archive:
        fp_11.8.800.94_archive\11_8_r800_94\flashplayer11_8r800_94_winax.exe

3. Configure the server by editing the self-documented "casparcg.config" file in
   a text editor.

4.
   1. Windows: start `casparcg_auto_restart.bat`, or `casparcg.exe` and `scanner.exe` separately.
   1. Linux: start the `run.sh` program or use tools/linux/start_docker.sh to run within docker (documentation is at the top of the file).

5. Connect to the Server from a client software, such as the "CasparCG Client"
   which is available as a separate download.

Documentation
-------------

The most up-to-date documentation is always available at https://casparcg.com/docs/wiki

Ask questions in the forum: https://casparcgforum.org/

### Capturing a channel in an HTML template

The HTML producer lists each channel as a video input and an audio input in
`navigator.mediaDevices.enumerateDevices()`. Both use the same device ID.
For example, to preview channel 1 in a `<video muted autoplay>` element, use
the following in a module script.

```js
const channel = { deviceId: { exact: "casparcg-channel-1" } };
const stream = await navigator.mediaDevices.getUserMedia({ video: channel, audio: channel });
document.querySelector("video").srcObject = stream;

// When the preview is no longer needed, stop its tracks.
window.addEventListener("pagehide", () => stream.getTracks().forEach(track => track.stop()));
```

The channel inputs support selection by `deviceId`. Video follows the mixed
channel output at its source resolution and field rate.
Audio uses the first stereo pair. Omit either constraint to capture just one track.
Call `track.getSettings()` to read the video display width, height and frame rate
or the audio channel count and sample rate. Cloned tracks report the same settings.
Requests without a channel device ID use CEF's normal devices. Use a separate
channel for the preview to avoid video or audio feedback.

Local files and localhost pages have access by default. To allow remote HTTPS
pages, set `<allow-remote-channel-capture>true</allow-remote-channel-capture>`
under `<html>` in `casparcg.config`. Enable this only if you trust every page
loaded in the HTML producer. They can read all channels without a prompt.

### Vulkan channel capture on Linux

Linux x86-64 builds with HTML enabled download and verify CEF 160.0.3 with
[shared video stream support](https://github.com/nxtedition/cef/tree/codex/shared-video-frame)
by default. For GPU capture, build with `-DENABLE_VULKAN=ON`. The Linux Docker
build already enables Vulkan.

To use a locally installed SDK, set `-DUSE_SYSTEM_CEF=ON`, `CEF_INCLUDE_PATH`
to the SDK root containing `include/cef_frame.h` and `CEF_LIB_PATH` to the
directory containing the matching `libcef.so` and `libcef_dll_wrapper.a`.
CMake checks the installed headers for the shared video stream API.

Select `<accelerator>vulkan</accelerator>` and set `<enable-gpu>true</enable-gpu>`
under `<html>`. Use the same GPU for Vulkan and Chromium. The default ANGLE
backend for this path is `gl-egl`, with Wayland preferred when available.

The mixer exports square-pixel 8-bit video as a DMA-BUF while a video track
is active. Each captured channel has its own CEF stream. The renderer passes
the imported WebCodecs frames directly to the video tracks with their original
timestamps. Capture drops a frame if the stream or browser is at capacity.
Outputs that need CPU pixels trigger a separate readback on demand.
Audio still uses shared memory.
Older CEF builds, unsupported formats and headless sessions use CPU capture.

Development
-----------

See [BUILDING](BUILDING.md) for instructions on how to build the CasparCG Server from source manually.

License
---------

CasparCG Server is distributed under the GNU General Public License GPLv3 or
higher, see [LICENSE](LICENSE) for details.

CasparCG Server uses the following third party libraries:
- FFmpeg (http://ffmpeg.org/) under the GPLv2 Licence.
  FFmpeg is a trademark of Fabrice Bellard, originator of the FFmpeg project.
- Threading Building Blocks (http://www.threadingbuildingblocks.org/) library under the GPLv2 Licence.
- SFML (http://www.sfml-dev.org/) under the zlib/libpng License.
- GLEW (http://glew.sourceforge.net) under the modified BSD License.
- boost (http://www.boost.org/) under the Boost Software License, version 1.0.
