#include "dma_buf.h"

#include "barrier.h"
#include "command_context.h"
#include "descriptor_pool.h"
#include "device.h"
#include "texture.h"
#include "transfer.h"
#include "vulkan_queue.h"

#include "vulkan_export_fragment.h"
#include "vulkan_export_vertex.h"

#include <common/log.h>

#include <mutex>
#include <unistd.h>

namespace caspar::accelerator::vulkan {
namespace {

constexpr auto format = vk::Format::eB8G8R8A8Unorm;
constexpr auto handle = vk::ExternalMemoryHandleTypeFlagBits::eDmaBufEXT;
constexpr auto usage  = vk::ImageUsageFlagBits::eColorAttachment | vk::ImageUsageFlagBits::eSampled;
constexpr auto tiling = vk::ImageTiling::eDrmFormatModifierEXT;

uint64_t select_modifier(vk::PhysicalDevice gpu)
{
    vk::DrmFormatModifierPropertiesListEXT list;
    vk::FormatProperties2                  props;
    props.pNext = &list;
    gpu.getFormatProperties2(format, &props);
    std::vector<vk::DrmFormatModifierPropertiesEXT> modifiers(list.drmFormatModifierCount);
    list.pDrmFormatModifierProperties = modifiers.data();
    gpu.getFormatProperties2(format, &props);

    for (auto& m : modifiers) {
        if (m.drmFormatModifierPlaneCount != 1)
            continue;
        vk::PhysicalDeviceImageDrmFormatModifierInfoEXT modifier(m.drmFormatModifier);
        vk::PhysicalDeviceExternalImageFormatInfo       external(handle);
        external.pNext = &modifier;
        vk::PhysicalDeviceImageFormatInfo2 info(format, vk::ImageType::e2D, tiling, usage);
        info.pNext = &external;
        vk::ExternalImageFormatProperties memory;
        vk::ImageFormatProperties2        result;
        result.pNext = &memory;
        if (gpu.getImageFormatProperties2(&info, &result) == vk::Result::eSuccess &&
            (memory.externalMemoryProperties.externalMemoryFeatures & vk::ExternalMemoryFeatureFlagBits::eExportable))
            return m.drmFormatModifier;
    }
    throw std::runtime_error("No exportable single-plane BGRA8 DRM modifier");
}

struct surface
{
    vk::UniqueDeviceMemory memory;
    vk::UniqueImage        image;
    vk::UniqueImageView    view;
    descriptor_pool        descriptors;
    vk::Extent2D           extent;
    vk::SubresourceLayout  plane;
    uint64_t               size;
    int                    fd       = -1;
    bool                   external = false;
    completion_token       pending;

    surface(device& owner, vk::DescriptorSetLayout layout, vk::Extent2D extent, uint64_t modifier)
        : descriptors(owner.getVkDevice(), layout, {{vk::DescriptorType::eCombinedImageSampler, 1}})
        , extent(extent)
    {
        auto                                        dev = owner.getVkDevice();
        vk::ImageDrmFormatModifierListCreateInfoEXT modifiers;
        modifiers.setDrmFormatModifiers(modifier);
        vk::ExternalMemoryImageCreateInfo external_info(handle);
        external_info.pNext = &modifiers;
        vk::ImageCreateInfo info({},
                                 vk::ImageType::e2D,
                                 format,
                                 vk::Extent3D(extent.width, extent.height, 1),
                                 1,
                                 1,
                                 vk::SampleCountFlagBits::e1,
                                 tiling,
                                 usage);
        info.pNext = &external_info;
        image      = dev.createImageUnique(info);

        const auto req   = dev.getImageMemoryRequirements(*image);
        const auto types = owner.getMemoryProperties();
        uint32_t   type  = 0;
        for (; type < types.memoryTypeCount; ++type) {
            if ((req.memoryTypeBits & (1u << type)) &&
                (types.memoryTypes[type].propertyFlags & vk::MemoryPropertyFlagBits::eDeviceLocal))
                break;
        }
        if (type == types.memoryTypeCount)
            throw std::runtime_error("No device-local DMA-BUF memory type");

        size = req.size;
        vk::MemoryDedicatedAllocateInfo dedicated(*image);
        vk::ExportMemoryAllocateInfo    export_info(handle);
        export_info.pNext = &dedicated;
        vk::MemoryAllocateInfo alloc(size, type);
        alloc.pNext = &export_info;
        memory      = dev.allocateMemoryUnique(alloc);
        dev.bindImageMemory(*image, *memory, 0);
        vk::ImageSubresourceRange range(vk::ImageAspectFlagBits::eColor, 0, 1, 0, 1);
        view  = dev.createImageViewUnique({{}, *image, vk::ImageViewType::e2D, format, {}, range});
        plane = dev.getImageSubresourceLayout(*image, {vk::ImageAspectFlagBits::eMemoryPlane0EXT, 0, 0});
        if (plane.rowPitch < extent.width * 4 || plane.rowPitch > INT32_MAX || plane.offset > size ||
            plane.rowPitch * extent.height > size - plane.offset)
            throw std::runtime_error("Unsupported DMA-BUF plane layout");
        fd = dev.getMemoryFdKHR({*memory, handle});
    }

    ~surface()
    {
        if (fd >= 0)
            close(fd);
    }
};

} // namespace

struct dma_buf_exporter::impl
{
    spl::shared_ptr<device>               owner;
    vk::Device                            dev;
    uint64_t                              modifier;
    command_context                       commands;
    vk::UniqueSampler                     sampler;
    vk::UniqueDescriptorSetLayout         set_layout;
    vk::UniquePipelineLayout              layout;
    vk::UniquePipeline                    pipeline;
    std::mutex                            mutex;
    std::vector<std::unique_ptr<surface>> free;

    explicit impl(spl::shared_ptr<device> owner)
        : owner(owner)
        , dev(owner->getVkDevice())
        , modifier(select_modifier(owner->dma_buf_device()))
        , commands(dev, owner->queue())
    {
        sampler = dev.createSamplerUnique({});
        vk::DescriptorSetLayoutBinding binding(
            0, vk::DescriptorType::eCombinedImageSampler, 1, vk::ShaderStageFlagBits::eFragment);
        set_layout = dev.createDescriptorSetLayoutUnique({{}, 1, &binding});
        layout     = dev.createPipelineLayoutUnique({{}, 1, &*set_layout});

        auto shader = [&](const auto& code) {
            return dev.createShaderModuleUnique({{}, sizeof(code) - 1, reinterpret_cast<const uint32_t*>(code)});
        };
        auto                                     vertex   = shader(export_vertex);
        auto                                     fragment = shader(export_fragment);
        vk::PipelineShaderStageCreateInfo        stages[] = {{{}, vk::ShaderStageFlagBits::eVertex, *vertex, "main"},
                                                             {{}, vk::ShaderStageFlagBits::eFragment, *fragment, "main"}};
        vk::PipelineVertexInputStateCreateInfo   inputs;
        vk::PipelineInputAssemblyStateCreateInfo assembly({}, vk::PrimitiveTopology::eTriangleList);
        vk::PipelineViewportStateCreateInfo      viewport({}, 1, nullptr, 1, nullptr);
        vk::PipelineRasterizationStateCreateInfo raster;
        raster.lineWidth = 1;
        vk::PipelineMultisampleStateCreateInfo samples;
        vk::PipelineColorBlendAttachmentState  color;
        color.colorWriteMask = vk::ColorComponentFlags(0xf);
        vk::PipelineColorBlendStateCreateInfo blend;
        blend.setAttachments(color);
        vk::DynamicState                   states[] = {vk::DynamicState::eViewport, vk::DynamicState::eScissor};
        vk::PipelineDynamicStateCreateInfo dynamic;
        dynamic.setDynamicStates(states);
        vk::PipelineRenderingCreateInfo rendering;
        rendering.setColorAttachmentFormats(format);
        vk::GraphicsPipelineCreateInfo info({},
                                            2,
                                            stages,
                                            &inputs,
                                            &assembly,
                                            nullptr,
                                            &viewport,
                                            &raster,
                                            &samples,
                                            nullptr,
                                            &blend,
                                            &dynamic,
                                            *layout);
        info.pNext = &rendering;
        pipeline   = dev.createGraphicsPipelineUnique(nullptr, info).value;
        CASPAR_LOG(info) << L"[Vulkan] Enabled BGRA8 DMA-BUF output for channel capture";
    }

    std::unique_ptr<surface> acquire(vk::Extent2D extent)
    {
        {
            std::lock_guard lock(mutex);
            while (!free.empty()) {
                auto item = std::move(free.back());
                free.pop_back();
                if (item->extent == extent)
                    return item;
            }
        }
        return std::make_unique<surface>(*owner, *set_layout, extent, modifier);
    }

    completion_token draw(texture& source, surface& dst)
    {
        const auto              set = dst.descriptors.allocate(1).front();
        vk::DescriptorImageInfo input(*sampler, source.view(), vk::ImageLayout::eShaderReadOnlyOptimal);
        dev.updateDescriptorSets(
            vk::WriteDescriptorSet(set, 0, 0, 1, vk::DescriptorType::eCombinedImageSampler, &input), {});
        const auto family = owner->queue()->family_index();
        return commands.record_and_submit([&](vk::CommandBuffer cmd) {
            using stage    = vk::PipelineStageFlagBits2;
            using access   = vk::AccessFlagBits2;
            using layout_t = vk::ImageLayout;
            transitionImageLayout(source.id(),
                                  layout_t::eRenderingLocalRead,
                                  access::eColorAttachmentWrite,
                                  stage::eColorAttachmentOutput,
                                  layout_t::eShaderReadOnlyOptimal,
                                  access::eShaderSampledRead,
                                  stage::eFragmentShader,
                                  cmd);

            vk::ImageMemoryBarrier2 barrier;
            barrier.image               = *dst.image;
            barrier.subresourceRange    = vk::ImageSubresourceRange(vk::ImageAspectFlagBits::eColor, 0, 1, 0, 1);
            barrier.srcQueueFamilyIndex = dst.external ? VK_QUEUE_FAMILY_EXTERNAL : VK_QUEUE_FAMILY_IGNORED;
            barrier.dstQueueFamilyIndex = dst.external ? family : VK_QUEUE_FAMILY_IGNORED;
            barrier.oldLayout           = dst.external ? layout_t::eGeneral : layout_t::eUndefined;
            barrier.newLayout           = layout_t::eColorAttachmentOptimal;
            barrier.dstAccessMask       = access::eColorAttachmentWrite;
            barrier.dstStageMask        = stage::eColorAttachmentOutput;
            vk::DependencyInfo dependency;
            dependency.setImageMemoryBarriers(barrier);
            cmd.pipelineBarrier2(dependency);

            vk::RenderingAttachmentInfo color;
            color.imageView   = *dst.view;
            color.imageLayout = layout_t::eColorAttachmentOptimal;
            color.loadOp      = vk::AttachmentLoadOp::eDontCare;
            color.storeOp     = vk::AttachmentStoreOp::eStore;
            vk::RenderingInfo render;
            render.renderArea = vk::Rect2D({0, 0}, dst.extent);
            render.layerCount = 1;
            render.setColorAttachments(color);
            cmd.beginRendering(render);
            cmd.setViewport(0, vk::Viewport(0, 0, float(dst.extent.width), float(dst.extent.height), 0, 1));
            cmd.setScissor(0, render.renderArea);
            cmd.bindPipeline(vk::PipelineBindPoint::eGraphics, *pipeline);
            cmd.bindDescriptorSets(vk::PipelineBindPoint::eGraphics, *layout, 0, set, {});
            cmd.draw(3, 1, 0, 0);
            cmd.endRendering();

            barrier.srcQueueFamilyIndex = family;
            barrier.dstQueueFamilyIndex = VK_QUEUE_FAMILY_EXTERNAL;
            barrier.oldLayout           = layout_t::eColorAttachmentOptimal;
            barrier.newLayout           = layout_t::eGeneral;
            barrier.srcAccessMask       = access::eColorAttachmentWrite;
            barrier.srcStageMask        = stage::eColorAttachmentOutput;
            barrier.dstAccessMask       = access::eNone;
            barrier.dstStageMask        = stage::eNone;
            cmd.pipelineBarrier2(dependency);
        });
    }
};

dma_buf_exporter::dma_buf_exporter(spl::shared_ptr<device> device)
    : impl_(std::make_shared<impl>(std::move(device)))
{
}

std::future<core::mixed_image> dma_buf_exporter::render(std::shared_ptr<texture> source)
{
    auto  dst         = impl_->acquire({uint32_t(source->width()), uint32_t(source->height())});
    auto* surface_ptr = dst.get();

    auto recycle = [self = impl_, dst = std::move(dst)](core::dma_buf* frame) mutable {
        // A mixer can discard the deferred future during shutdown.
        if (dst->pending)
            self->commands.wait(dst->pending, UINT64_MAX);
        if (frame->reusable) {
            std::lock_guard lock(self->mutex);
            self->free.push_back(std::move(dst));
        }
        delete frame;
    };

    auto buffer             = std::shared_ptr<core::dma_buf>(new core::dma_buf, std::move(recycle));
    buffer->fd              = surface_ptr->fd;
    buffer->offset          = surface_ptr->plane.offset;
    buffer->stride          = static_cast<uint32_t>(surface_ptr->plane.rowPitch);
    buffer->allocation_size = surface_ptr->size;
    buffer->modifier        = impl_->modifier;

    auto readback    = [owner = impl_->owner, source] { return owner->transfer().copy_async(source, true).get(); };
    buffer->readback = std::async(std::launch::deferred, std::move(readback)).share();

    surface_ptr->pending  = impl_->draw(*source, *surface_ptr);
    surface_ptr->external = true;
    return std::async(std::launch::deferred, [self = impl_, buffer = std::move(buffer), surface_ptr]() mutable {
        // The mixer resolves this future one tick later. Only wait for the GPU
        // timeline, without mapping any pixels or blocking the CEF UI thread.
        self->commands.wait(surface_ptr->pending, UINT64_MAX);
        surface_ptr->pending = {};
        return core::mixed_image{{}, nullptr, std::move(buffer)};
    });
}

} // namespace caspar::accelerator::vulkan
