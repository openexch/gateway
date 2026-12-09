# A test target of the fixture (under its tests/): its control is the point, so the release guard exempts it.
add_library(test_only INTERFACE)
set_property(TARGET test_only PROPERTY COMPILE_DEFINITIONS GW_NC_BODY_USER)
set_property(TARGET test_only PROPERTY INTERFACE_COMPILE_DEFINITIONS GW_TC_ANY)
