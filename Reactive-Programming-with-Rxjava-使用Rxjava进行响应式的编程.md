本文翻译自Ben Christensen 的大作.

Rxjava是为java和android开发人员提供响应式编程的一种类库，它是受到函数式编程的影响与启发而形成的。它采用函数组合方式，避免全局状态和消除副作用(side effects)，通过使用流的思考方式，优雅地解决异步编程和基于事件编程的种种问题。它基于观察者范式(observer pattern)，但是对观察者范式扩展了许多强大的操作符，允许对流或者事件进行组合、转化、调度、限额、异常处理以及生命周期管理等操作。所以叫Extension,RX(Reactive extension)。

Rxjava 是一个成熟的开源类库，它已经在业界被广泛采用，使用在服务器端和android客户端。它还有一个活跃的开发者社区，讨论使用rxjava构建的应用和响应式编程。

本文会介绍Rxjava的概览，它是什么，怎么工作的。

首先我们来看下什么是响应式编程，它是一种通用的编程方式，专注于根据变化来响应，如根据事件或者数据变化，来激发动作等。等等...,这个不是我们在日常命令式编程里经常遇到的吗？ 回调函数是一种命令式编程的实现响应式编程的方法。电子表格Excel是一个很好的例子，当单元格A1里的数据依赖单元格B2的数据，当B2数据变化了，单元格A1里的数据自动变化。

> 函数式响应编程
   尽管函数式编程对Rx （Reactive Extension, rxjava是根据RX的规范实现的）影响很大，但是RX不是FRP (functional Reactive Programming)。 FRP是一种特定的类型的响应式编程的概念，它涉及到持续时间(Continuous Time implementation)等概念。然而Rxjava仅仅处理基于时间的离散事件。这个理解起来有点抽象。然而FRP已经在rxjava之前已经沿用了多年。作为结果， Rxjava没有一个特有的名词来定义它的编程模式, Reactive Programming是一个不错的选择。它们两不是一个概念，记住FRP是特定类型的编程模式。在本文里我们会采用响应式(reactive)名词，使用响应式+函数式的方式来解释Rxjava的使用。当解释命令式编程(imperative)时候我们使用命令式(imperative)这个名词，我们会对这两种模型进行对比，以便大家更好的理解。

回到现在今天的计算机世界，所有的软件基本上看来都是命令式的，甚至到操作系统层次和硬件层次。熟悉Shell的同学更是容易理解，输入一个命令，Shell回复你一个结果。必须明确告诉计算机需要做什么，如何一步步操作。但是人类大脑不是像CPU这样工作的，所以我们给它添加了抽象。响应式编程也是一种抽象，就像操作系统是对硬件的抽象，SQL语句是对数据的抽象，所以响应式编程也是一样，没有什么特殊的。

响应式编程是一种编程方法，它是构建在命令式系统基础上的一种抽象，使得我们可以方便地编写异步和基于事件的程序，而无需像机器一样的思考方式(命令式)，比如解决一些问题需要定义复杂的交互状态，这些状态还跨越线程和网络边界等等，太复杂了。由于涉及到并发和并行，如何正确和有效使用它们是非常具有挑战性的。在java社区里，研究并发编程的，有2本书值得推荐Braian Goetz 写的《Java Concurrency In Practice 》，和 大牛 Doug Lea的经典《Concurrent Programming In Java》， 没有读过的，推荐一下。这些社区里关注的是所谓的 “Mechanical Sympathy”， 直面翻译就是贴近机器来编写代码，在通用硬件（commdiy hardware)上，利用java语言，充分地发挥了硬件能力. 这种方式代表了你掌握并发编程的深度、广度与复杂度。一旦你参与在这个社区中与这些专家交流，你会意识到编写高性能，高效率、可扩展性、正确的并发软件是多么困难，甚至我们还没有扩展到分布式系统。 然而从我们开始使用Rxjava以来，使我们坚信rxjava带来的多大便利性。
所以对于响应式编程的简单答案，就是解决并发和并行的抽象。从更加口语的说法是解决所谓的回调地狱（callback hell)，这个是采用命令式编程理念方式来解决响应式和异步编程带来的后果，即callback hell. 我们给这个方式取个名字叫reactive-imperative, Rxjava实现的响应式编程受到函数式编程概念的影响，使用定义式的方法来解决命令式编程理念带来异步问题产生的后果。为了方便对比我们把RXjava的方式叫做reactive-functional.

## 那么什么时候可以使用响应式的编程呢？

响应式的编程通常在如下的场景下非常有用：
* 处理用户输入事件或者其他，如鼠标移动、点击、键盘输入、GPS信号变化，触摸屏幕等事件。
* 响应和处理来自网络和磁盘的IO事件(这类事件对延迟很敏感)。IO事件本身就是异步的.
* 处理来自生产者发送的事件或者数据，通常情况来讲它是不可控的，如来自系统的系统事件，触摸屏幕、GPS信号等事件，来自硬件的信令，传感器上传来的信令等等。

现在设想如果只需要处理一个事件流的系统而言，Reactive-imperative的编程方式即带callback的方式将会很好的工作，reactive-functional的方式并没有带来更多的好处。 如果你有几百个事件流的系统，但是这些事件流他们之间是独立的，没有事件流之间存在依赖，那么reactive-imperative的方式仍然能很好的工作。更直接的说，对于这些场景命令式的方法将会更加有效，因为它没有reactive-funcational这一层的抽象。
然而如果你的程序是需要捆绑处理这些事件，或者来自程序或者网络的异步响应，在他们之间有条件逻辑关系，必须要处理失败场景，如支付失败后的补偿交易，在这些调用基础上的资源释放等问题。这个时候采用reactive-imperative的方式会急剧增加复杂度，而reactive-functional开始有了用武之地。一个讲法是比较普遍接受的，rx的编程理念会有一个更高的学习曲线和门槛，但是复杂度的天花板要比reactive-impreactive的方式低的多。
所以这个就是Reactive-Extension RX和rxjava的设计来源.

## Rxjava是如何工作的？

Rxjava的核心是Observable的类型，它代表了一个事件流或者数据流，它试图以推(push)的方式工作，即所谓的响应式。但是也会尝试使用拉(pull)的方式工作。它是后加载的而不是即时运行(lazy vs eager)。它可以使用异步也可以使用同步的方式。可以表示0个或者1个或者多个或者无限个数值或者基于时间的事件。
这里有太多的困惑或者细节需要解释，但是我们会慢慢解释。

* Push vs Pull

Rxjava 之所以称为reactive，是因为它支持推送(push)模式。 所以它的入口Observable和Observer类型需要支持事件的推送，通常意义上它会通过异步的方式来实现。但是Observable类型也支持异步订阅渠道即也叫做async-pull异步拉的方式，即在异步系统里支持所谓的流控(flow control)和背压(backpressure)，我们会稍后解释。

为了支持通过推方式收到事件，一个观察者和被观察者(Observable/Observer) 通过订阅动作连接在一起。一个Observable代表数据流，能被Observer订阅。

```java

interface Observable<T> {
    Subscription subscribe(Observer s)
}

```

在订阅方，有三类事件可以推送到Observer
* 数据通过 onNext() 方法推送
* 错误(异常Exceptions和可抛异常Throwables)通过onError()方法推送
* 数据或者事件流完成的通知通过onCompleted()方法推送

```java
interface Observer<T> {
    void onNext(T t)
    void onError(Throwable t)
    void onCompleted()
}
```
onNext()方法可能不会被调用、或者被调用一次、多次、无数次. onError()或者onCompleted()方法是终止事件，意味着，他们只能被调用一次。
当这种终止事件发送以后，被观察的事件就被终止了，没有进一步的事件会被发送。然而终止事件可能从来就不会被发送，如果这种事件是无穷尽的，比如GPS事件等。

* Async vs Sync 同步与异步
通常来讲, Observable 应该是异步的，但是也不一定必须这么做。Observable 也可以是同步的，实际上它默认是同步模式的。Rxjava是不会主动添加异步能力，除非你需要它的时候。一个同步的Observable在订阅者的线程中工作，包括被订阅，发送数据，发送完成事件等动作均在订阅者线程中完成。
如果该Observable里被IO事件阻塞，那么将会阻塞订阅者线程、一直等到该IO动作返回，才会发送如onNext()事件。
比如如下的例子是同步的：
```java
Observable.create( s-> {
     s.onNext("Hello World!");
     s.onCompleted();
}
).subscribe(hello -> System.out.println(hello));

```
现在你可能觉得，这个不像是reactive系统应该有的动作。在有阻塞IO的动作下，使用同步的Observable是错误的做法。然而有许多场景是没有涉及阻塞IO动作的，比如从本地缓存中获取数据。上面的Hello World的例子就不需要异步Observable,事实上添加了异步功能后，单次的动作会变慢，因为你需要额外线程调度、切换。
RXjava的Observable对于异步或者同步是无感知的，就是说对于并行动作是否存在或者从哪里来并不是很关心，你只需要在需要的时候添加这个能力就可以了。为什么这么设计，这样的好处是什么呢？
首先,并发可能来自不同的地方，不仅仅是线程池，eventloop、actor等等。如果数据源本身就是异步的，比如数据源来自一个event loop，这种情况下Rxjava就不能添加异步能力了。
在某些场景下使用同步的场景也是正确的，比如：

### 访问本地内存数据
   如果数据在本地缓存中，它们的访问速度在毫秒或者纳秒级别，这种情况下无需添加异步能力，Observable可以直接同步的获取数据，并且发送到订阅者，这个时候是使用订阅者线程，比如下面的代码：
```java
Observable.create(s -> {
s.onNext(cache.get(SOME_KEY));
s.onCompleted();
}).subscribe(value -> System.out.println(value));
``` 
  异步的能力的添加也非常的灵活，如果在本地缓存那么同步发送，如果不是则异步调用网络请求，等待数据到达后发送，可以由如下示意代码：
```java
// pseudo-code
Observable.create(s -> {
T fromCache = getFromCache(SOME_KEY);
if(fromCache != null) {
// emit synchronously
s.onNext(fromCache);
s.onCompleted();
} else {
// fetch asynchronously
getDataAsynchronously(SOME_KEY)
.onResponse(v -> {
putInCache(SOME_KEY, v);
s.onNext(v);
s.onCompleted();
})
.onFailure(exception -> {
s.onError(exception);
});
}
}).subscribe(s -> System.out.println(s));

```
### 同步计算

更加常见的一个场景是获取数据后需要对数据进行一些运算，在Rxjava中是通过操作符来实现的。比如对事件流进行组合和转换操作。Rxjava中有很多操作符可以完成这类操作，比如map(),filter(),take(),flatMap(),groupBy()等等。大多数的操作符是同步的，意味着当这些操作符在onNext()方法收到数据的时候是进行同步运算的。当然这个是从考虑性能的原因，才采用同步的方式。看下如下例子：
```java
Observable<Integer> o = Observable.create(s -> {
  s.onNext(1);
  s.onNext(2);
  s.onNext(3);
  s.onCompleted();
});
o.map(i -> "Number " + i)
.subscribe(s -> System.out.println(s));
```
如果map()操作默认是异步的，那么每收到一个数据(1,2,3)都应该放到单独的线程中运行字符串连接的工作("Number"+i)。显然这个方式不是很有效，会带来过多的线程切换、调度等等。

