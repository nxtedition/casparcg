#pragma once

#include <common/memory.h>
#include <core/mixer/image/image_mixer.h>

namespace caspar::accelerator::vulkan {

class device;
class texture;

class dma_buf_exporter
{
  public:
    explicit dma_buf_exporter(spl::shared_ptr<device> device);
    std::future<core::mixed_image> render(std::shared_ptr<texture> source);

  private:
    struct impl;
    std::shared_ptr<impl> impl_;
};

} // namespace caspar::accelerator::vulkan
