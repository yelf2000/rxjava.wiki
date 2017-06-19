# Reactive Streams
  Reactive Streams的目标是为带背压(backpressure)异步的流处理提供标准.
  
  目前在Maven中心的最新版本是：
   ```xml
  <dependency>
  <groupId>org.reactivestreams</groupId>
  <artifactId>reactive-streams</artifactId>
  <version>1.0.0</version>
</dependency>
<dependency>
  <groupId>org.reactivestreams</groupId>
  <artifactId>reactive-streams-tck</artifactId>
  <version>1.0.0</version>
  <scope>test</scope>
</dependency>
```
# Reactive Streams的目标、设计与范畴
  在一个异步的系统中处理流数据，尤其是活跃的数据它的容量是未确定的时候，需要一些特殊的处理。最突出问题是
需要控制资源消耗，比如一个快速发送数据的数据源不要淹没它的目标。为了支持并行使用计算资源，
如何合理地协调网络上的多台主机或者单台机上的多个CPU，异步是必须的。
Reactive Streams的设计目标是控制跨越异步边界的流数据交换，设想传递元素到另外一个线程或者线程池的情况下，确保
接受端无须被迫缓存任意数量的数据。换句话说，背压是这个模型的必可缺少的一部分，允许调节线程之间通讯的队列能被用来划分边界。
如果背压的信号是同步的那么异步处理能带来好处是持否定态度的，需要关注实现reactive Strams 非阻塞的、异步的方方面面。




  