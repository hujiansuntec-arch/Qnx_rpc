#!/usr/bin/env bash
LOCATIONPATH=${BSP_ROOT}/baidu/cdc-os/framework/polarisrpc-qnx/interface/proto
SRC=${LOCATIONPATH}/src
OUTPUT=${LOCATIONPATH}/c++

for file in $SRC/*
do
    if test -f $file
    then
        export LD_LIBRARY_PATH=${BSP_ROOT}/../../../JIDLCompiler/lib:$LD_LIBRARY_PATH
        ${BSP_ROOT}/../../../JIDLCompiler/bin/protoc -I=$SRC --cpp_out=$OUTPUT $file
        mv $OUTPUT/*.h $OUTPUT/include/proto
    fi
done