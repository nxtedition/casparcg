// Installed in the main frame before any template scripts run.
((channels, subscribe) => {
    const devices = navigator.mediaDevices;
    if (!devices || !channels.length || typeof MediaStreamTrackGenerator === "undefined")
        return;

    const enumerate = devices.enumerateDevices.bind(devices);
    const capture = devices.getUserMedia.bind(devices);
    const inputs = new Map();
    for (const channel of channels) {
        const deviceId = `casparcg-channel-${channel}`;
        inputs.set(deviceId, { channel, video: new Set(), audio: new Set() });
    }

    devices.enumerateDevices = async () => {
        const result = await enumerate();
        for (const [deviceId, { channel }] of inputs) {
            for (const kind of ["videoinput", "audioinput"]) {
                const info = { deviceId, groupId: deviceId, kind, label: `CasparCG Channel ${channel}` };
                result.push({ ...info, toJSON: () => ({ ...info }) });
            }
        }
        return result;
    };

    function select(constraint) {
        const id = constraint?.deviceId;
        const ids = [id?.exact ?? id?.ideal ?? id].flat();
        const match = ids.find(value => inputs.has(value));
        if (!match && ids.some(value => typeof value === "string" && value.startsWith("casparcg-channel-")))
            throw new DOMException("Unknown CasparCG channel", "NotFoundError");
        return match;
    }

    function addTrack(stream, deviceId, kind) {
        const input = inputs.get(deviceId);
        const writers = input[kind];
        const track = new MediaStreamTrackGenerator({ kind });
        const writer = track.writable.getWriter();
        const settings = track.getSettings.bind(track);
        Object.defineProperty(track, "label", { value: `CasparCG Channel ${input.channel}` });
        track.getSettings = () => ({ ...settings(), deviceId, groupId: deviceId });
        const update = () => subscribe(input.channel, input.video.size > 0, input.audio.size > 0);
        // Chromium rejects the next write after the last track or clone stops.
        const release = () => {
            writers.delete(writer);
            if (!writers.size)
                update();
        };
        writer.closed.then(release, release);
        stream.addTrack(track);
        writers.add(writer);
        if (writers.size === 1)
            update();
    }

    devices.getUserMedia = async constraints => {
        const video = select(constraints?.video);
        const audio = select(constraints?.audio);
        if (!video && !audio)
            return capture(constraints);

        const native = { video: video ? false : constraints.video, audio: audio ? false : constraints.audio };
        const stream = native.video || native.audio ? await capture(native) : new MediaStream();
        try {
            if (video)
                addTrack(stream, video, "video");
            if (audio)
                addTrack(stream, audio, "audio");
            return stream;
        } catch (error) {
            stream.getTracks().forEach(track => track.stop());
            throw error;
        }
    };

    function write(writers, frame) {
        for (const writer of writers) {
            if (writer.desiredSize > 0) {
                const copy = frame.clone();
                writer.write(copy).catch(() => copy.close());
            }
        }
        frame.close();
    }

    return (channel, timestamp, width, height, displayWidth, sampleRate, video, audio) => {
        const input = inputs.get(`casparcg-channel-${channel}`);
        if (video && input.video.size) {
            write(input.video, new VideoFrame(video, {
                format: "BGRA", codedWidth: width, codedHeight: height, displayWidth, displayHeight: height,
                timestamp, transfer: [video]
            }));
        }
        if (audio && input.audio.size) {
            write(input.audio, new AudioData({
                format: "s32", sampleRate, numberOfChannels: 2, numberOfFrames: audio.byteLength / 8,
                timestamp, data: audio, transfer: [audio]
            }));
        }
    };
})
