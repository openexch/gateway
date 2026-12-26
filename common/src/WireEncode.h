#ifndef GATEWAY_COMMON_SRC_WIRE_ENCODE_H
#define GATEWAY_COMMON_SRC_WIRE_ENCODE_H

#include <cstddef>
#include <cstdint>

#include "gateway/common/Wire.h"

// The two pieces every command encoder shares (Wire.cpp: the queries; OrderEntry.cpp: the writes). Private to the
// library sources. The header carries the version it is given; the generated encoder alone would stamp its own.

namespace openexchange { namespace gateway { namespace wire { namespace detail {

template<typename M>
M *wrapCommand(M &encoder, std::uint16_t version, std::uint8_t *buffer, std::size_t capacity) noexcept
{
    if (nullptr == buffer || capacity < HEADER_LENGTH + M::sbeBlockLength())
    {
        return nullptr;
    }
    encoder.wrapAndApplyHeader(reinterpret_cast<char *>(buffer), 0, capacity);
    money::MessageHeader(reinterpret_cast<char *>(buffer), 0, capacity, 0).version(version);
    return &encoder;
}

template<typename M>
std::size_t lengthOf(const M &) noexcept
{
    return HEADER_LENGTH + M::sbeBlockLength();
}

}}}}

#endif
