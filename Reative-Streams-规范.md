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
   定义这个规范的意图是允许创建许多实现符合这个规范的流处理程序，他们之间可以无缝操作，在处理整个流应用的过程中保留上述的好处和特性。
   需要注意的是精确的来说流处理的一些本质的工作如转化、分割、合并等没有在本规范中覆盖。Reactive Streams仅仅关注在不同的Api 组件中调解流数据。 在这些Api组件中基础的捆绑流数据等动作已经被表达过了。
   
   总之，Reactive Streams是一个在JVM上为面向流处理类库而设计的一个标准和规范：
      * 按顺序处理
      * 一个潜在可能无边界的元素或者数据
      * 在组件之间异步专递元素
      * 带强制性的非阻塞的背压支持
   Reactive Streams的规范包括2方面的内容：
      * API 规范，指定了实现这个规范的类型与各种不同的流处理实现的相互操作。
      * TCK(THe Technology Compatibility Kit) 兼容性测试工具
   实现这个规范时候，允许添加自己的特性，只要能通过TCK的测试。
   
  ## API Components ,API 组件
     API组件定义了如下的组件，在你的Reactive Streams上必须要实现的：
      * Publish 发布者
      * Subscriber 订阅者
      * Subscription 订阅
      * Processor 处理器
    一个Publish 发布者提供一个可能无边界的连续元素组合，当收到订阅需求时候推送给订阅者。
    作为调用Publish.subscribe(Subsciber)的响应，Subscriber的方法可能的调用顺序需要遵守如下约定：
       ```java
        onSubscribe onNext* (onError | onComplete)?
       ```





  