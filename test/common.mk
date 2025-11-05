ifndef QCONFIG
QCONFIG=qconfig.mk
endif
include $(QCONFIG)

define install_extra
    $(CP_HOST) $(BUILDNAME) $(BSP_ROOT)/baidu/cdc-os/sdk/$(if $(filter $(BUILD_TYPE),SO),lib,bin)/ $(NEWLINE)
    $(if $(wildcard $(PUBLIC_INCVPATH)),$(CP_HOST) -r $(PUBLIC_INCVPATH) $(BSP_ROOT)/baidu/cdc-os/sdk/include/,) $(NEWLINE)
    $(if $(wildcard $(LOCAL_THRUSTER_CONFIG)),$(CP_HOST) $(LOCAL_THRUSTER_CONFIG) $(BSP_ROOT)/baidu/cdc-os/sdk/etc/thruster,) $(NEWLINE)
endef

define PINFO
PINFO DESCRIPTION=$(NAME)
endef

USEFILE=

BUILD_NO_SAR=true

VERSION_TAG_SO=$(space)

LDFLAGS += \
    -Wl,--no-undefined -g

EXTRA_INCVPATH += \
    $(BSP_ROOT)/baidu/cdc-os/sdk/include

EXTRA_LIBVPATH += \
    $(BSP_ROOT)/baidu/cdc-os/sdk/lib \
    $(BSP_ROOT)/baidu/cdc-os/framework/apus/lib \

NAME = fdbus_client_test

EXTRA_INCVPATH += \
    ../include \

# libpolaris_communication_proxy
EXTRA_INCVPATH += \
    ../../interface/include \
    ../../interface/public \
    ../../../example \
    ${BAIDU_CDC_SDK}/include/fdbus \
    ${BAIDU_CDC_SDK}/include \
    ${BAIDU_CDC_SDK}/include/proto \
    $(BAIDU_CDC_SOA)/include

# polaris_core
# polaris_thruster
LIBS += \
    polaris_core \
    polaris_thruster \
    fdbus \
    test_proto \
    protobuf \
    protobuf-lite \
    polaris_rpc_info \
    polaris_rpc

include $(MKFILES_ROOT)/qtargets.mk
