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
    -Wl,--no-undefined

EXTRA_INCVPATH += \
    $(BSP_ROOT)/baidu/cdc-os/sdk/include

EXTRA_LIBVPATH += \
    $(BSP_ROOT)/baidu/cdc-os/sdk/lib \
    $(BSP_ROOT)/baidu/cdc-os/framework/apus/lib \

NAME = polaris_rpc

EXTRA_INCVPATH += \
    ../include \

# libpolaris_communication_proxy
EXTRA_INCVPATH += \
    ../../interface/include \
    ../../interface/public \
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
    protobuf \
    protobuf-lite \
    polaris_rpc_info

CXXFLAGS += -g -O2

EXTRA_CFLAGS += -DQNX -DCONFIG_DEBUG_LOG -DCONFIG_LOG_TO_STDOUT

LOCAL_THRUSTER_CONFIG := $(abspath ../polaris_rpc.tc)

include $(MKFILES_ROOT)/qtargets.mk
