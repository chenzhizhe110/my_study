package com.chen.reactor;
import java.util.List;
//https://projectreactor.io/docs/core/release/reference/coreFeatures/programmatically-creating-sequence.html
//假设你使用一个基于监听器的 API。它按块处理数据，并有两个事件：（1）数据块准备就绪；（2）处理完成（终止事件），如接口所示

interface MyEventListener<T> {
    void onDataChunk(List<T> chunk);
    void processComplete();
}