#version 450

layout(binding = 0) uniform sampler2D source;
layout(location = 0) out vec4 result;

void main()
{
    // The mixer's RGBA attachment stores premultiplied BGRA bytes. The
    // external BGRA attachment expects straight RGBA shader output.
    vec4 c = texelFetch(source, ivec2(gl_FragCoord.xy), 0).bgra;
    result = c.a > 0.0 ? vec4(c.rgb / c.a, c.a) : vec4(0.0);
}
