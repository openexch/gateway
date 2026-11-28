#ifndef GATEWAY_FIX_TLS_MATERIAL_H
#define GATEWAY_FIX_TLS_MATERIAL_H

#include <boost/asio/ssl/context.hpp>

#include "FixTransport.h"

// The server TLS context loadTlsMaterial builds (private to the fix sources: FixTransport.cpp and FixListener.cpp).

namespace openexchange { namespace gateway { namespace fix {

struct TlsMaterial
{
    TlsMaterial() : context(boost::asio::ssl::context::tls_server) {}
    boost::asio::ssl::context context;
    TlsMinVersion minVersion = TlsMinVersion::TLS1_3;
};

}}}

#endif
