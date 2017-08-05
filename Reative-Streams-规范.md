---
title: reactive-stream-standard
date: 2017-08-05 23:14:54
tags:
---

# Reactive Streams #

Reactive Streams 是为支持非阻塞背压(backpressure)的异步流处理提供标准.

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

## 目标、设计与范畴 ##


在一个异步的系统中处理流数据，尤其是针对一些活跃的数据流，它的容量是未确定的时候，需要一些特殊的处理。最突出问题是需要控制资源消耗，比如一个快速发送数据的数据源不要淹没它的目标。为了支持并行使用计算资源，合理地协调网络上的多台主机或者单台机上的多个CPU一起工作，异步是必须的。

Reactive Streams的设计目标是管控跨越异步边界的流数据交换，听起来有点拗口。设想这么个场景，传递数据到另外一个线程或者线程池的情况下，确保接受端无须被迫缓存任意数量的数据。换句话说，背压是这个模型的必可缺少的一部分，允许调节线程之间通讯的队列能被用来划分边界。如果背压的信号是同步的那么异步处理能带来好处是持否定态度的，需要关注实现reactive Streams 规范的类库是否遵循非阻塞的、异步的这些规定。


定义这个规范的意图是允许大家创建实现符合这个规范的流处理类库，它们之间可以无缝操作，在处理整个流应用的过程中保留上述的好处和特性。

需要注意的是，精确的来说，流处理的一些本质的工作如转化、分割、合并等没有在本规范中覆盖。Reactive Streams仅仅关注在不同的[Api组件](#api-components)中调解流数据。 

总之，Reactive Streams是一个在JVM上为面向流处理类库而设计的一个标准和规范：

-  按顺序处理
-  一个可能无边界的元素或者数据流
-  异步地在组件之间专递元素
-  支持强制性非阻塞背压


Reactive Streams的规范包括如下两方面的内容：

***API 规范*** 指定了实现这个规范的类型，以及各种不同的流处理类库之间可操作性。

***TCK(THe Technology Compatibility Kit) 兼容性测试工具*** 一个用来测试这个规范的标准测试套件。

Reactive Streams的各种实现类库在实现这个规范时候，允许添加自己的特性，只要能通过TCK的测试。
   
 ###  API 组件 ###
API组件定义了如下的组件，在Reactive Streams的实现上必须要提供这些组件。
1. Publish 发布者
2. Subscriber 订阅者
3. Subscription 订阅
4. Processor 处理器
    
一个 *Publish* 发布者提供一个可能无边界的连续元素组合，当收到订阅需求时候把它推送给订阅者。

在调用 `Publish.subscribe(Subsciber)` 后，订阅者 `Subscriber` 的方法被调用的顺序需要遵守如下约定：

```
onSubscribe onNext* (onError | onComplete)?
```

这个意味着 `onSubscribe` 方法总是会被调用到，紧跟着0~n次的`onNext` 的信令（是由`Subscriber`请求的)。 如果有错误的话，那么跟随着一个`onError`信号。如果没有更多的数据到达的时候而且只要`Subscription`没有被取消，那么收到一个`onCompelte`信令

#### 注意

- 本规范中使用的名词来自ietf的rfc  https://www.ietf.org/rfc/rfc2119.txt

### 目录

| 名词                       | 定义                                                                                             |
| ------------------------- | ------------------------------------------------------------------------------------------------------ |
| <a name="term_signal">Signal，信令</a> | 作为名词: 指一个方法如 `onSubscribe`, `onNext`, `onComplete`, `onError`, `request(n)` 或者 `cancel` . 作为一个动词: 调用或者发送一个信令. |
| <a name="term_demand">Demand 请求</a> | 作为名词,是被一个订阅者请求了，即将被发布者推送到订阅者的聚合元素. 作为动词, 是指需要 `请求`ing 更多数据|
| <a name="term_sync">同步地 Synchronous(ly)</a> | 在调用线程中执行  |
| <a name="term_return_normally">Return normally 正常返回</a> | 永远仅返回给调用者一个预先定义类型的值，唯一的告知错误信令信息到`订阅者 Subscriber`的方式是通过OnError方法|
| <a name="term_responsivity">Responsivity 响应度</a> | 响应的敏捷度. 在本文中指的是，任何组件不能影响其他组件的响应度 |
| <a name="term_non-obstructing">Non-obstructing 无阻塞</a> | 描述一个方法的尽可能快的在调用用线程上快速执行的质量. 这个意味着，尽量避免重度计算或者一些其他的工作会延缓调用线程的执行|
| <a name="term_terminal_state">Terminal state 终止状态</a> | 发布者：当 `onComplete` or `onError` 信令发布了时候，发布者终止发送. 订阅者: 当收到 `onComplete` or `onError` 信令，停止接受新信令.|
| <a name="term_nop">NOP</a> | 执行动作对调用线程没有影响,可以被安全的多次执行|
| <a name="term_ext_sync">External synchronization 外部同步</a> | 线程安全的访问与协调等方便的问题没有在这个规范里定义，可以使用`atomics`,` monitors` 或者`locks`等技术实现，但是不做限制 |

### 规范定义

#### 1. Publisher 发布者 ([代码](https://github.com/reactive-streams/reactive-streams-jvm/blob/v1.0.0/api/src/main/java/org/reactivestreams/Publisher.java))

```java
public interface Publisher<T> {
    public void subscribe(Subscriber<? super T> s);
}
````


| 编号 | 规则 |
| - | - |
| <a name="1.1">1</a>       | 所有的从`Publish` 发送到`Subscriber`的`onNext` 信令数量，必须少于或者等于所有的从 `Subscriber`的 `Subscription`上请求的数量. |
| [:注解:](#1.1 "1.1 注解") |*定义这条规则的目的是确保发布者不会发送比订阅者要求更多的数据.这里有个默认的隐含规则，即请求更多元素的需求将会被收到元素后才会被满足，也就是说这里隐含了一个`happens-before`的关系。关于`hanppens-before`的说明可以参考jvm 内存模型的文档.|
| <a name="1.2">2</a>       | 一个发布者可能发送比`订阅者`的请求更少的 `onNext`信令并且通过发送`onComplete`或者`onError`来终止订阅者订阅 |
| [:注解:](#1.2 "1.2 explained") | *定义这个规则的目的是清楚地描述一个发布者不能保证它能发出和订阅者请求一样多的数据. 简单的来说它有可能不能产生这么多的数据，或者发布者处于错误的状态,或者是没有数据或者已经完成的状态,这个时候发布者已经不能再发送数据了* |
| <a name="1.3">3</a>       | 发送到`订阅者`的`onSubscribe`, `onNext`, `onError` 和 `onComplete`的信令必须通过线程安全的模式,可以通过 [external synchronization 外部同步](#term_ext_sync). |
| [:注解:](#1.3 "1.3 explained") | * 这个规则的目的是当发布者试图通过多线程来发送信令的时候确保 [external synchronization 外部同步](#term_ext_sync)被使用* |
| <a name="1.4">4</a>       | 如果一个 `Publisher 发布者` 失败了，必须发出 `onError`信令. |
| [:注解:](#1.4 "1.4 explained") | *这个规则的目的是确保一个发布者必须有责任去告知它的订阅者，如果它已经发生错误不能再发送数据了。那么这个时候订阅者可以有机会去做一些资源释放或者处理发布者失败的动作.* |
| <a name="1.5">5</a>       | 如果一个 `Publisher 发布者` 成功终止(有限流),它必须发送出一个 `onComplete`信令. |
| [:注解:](#1.5 "1.5 explained") | *这个规则的目的是确保这个是一个发布者的责任，当它到达一个[terminal state 终止状态](#term_terminal-state)的时候，它需要告知订阅者，订阅者可以根据这个信号来清理资源等等* |
| <a name="1.6">6</a>       |当一个 `Publisher 发布者`发出 `onError` 或者 `onComplete`  信令到 `Subscriber订阅者`的时候,  `Subscriber 订阅者`的 `Subscription` 必须认为是取消了. |
| [:注解:](#1.6 "1.6 explained") | *这个规则的目的是确保当`发布者`发出`onError` 或者 `onComplete`信令的时候，订阅者都相同对待，都应该取消* |
| <a name="1.7">7</a>       | 当一个 [terminal state 终止状态](#term_terminal-state) 的信令(`onError`, `onComplete`)被发送后, 之后就不会再发送更多的信令了. |
| [:注解:](#1.7 "1.7 explained") | *这个规则的目的是确保 onError 和 onComplete 是发布者和订阅者之间的最终状态.* |
| <a name="1.8">8</a>       | 如果一个 `Subscription 订阅` 已经被取消了，它的订阅者必须永久地停止接受信令 |
| [:注解:](#1.8 "1.8 explained") | *这个规则的目的是确保，当 订阅者调用订阅取消的方法`Subscription.cancel()`的时候, 发布者尊重订阅者的取消请求。 *eventually cannel最终取消* 的意思是取消的动作是由于可能是异步的原因，它是异步到达的。|
| <a name="1.9">9</a>       |  `Publisher.subscribe` 必须在发送其他任何信令前调用`Subscriber 订阅者` 的`onSubscribe`而且必须 [return normally 正常返回](#term_return_normally)除了提供的`Subscriber 订阅者`为空的时候，这个时候必须抛出`java.lang.NullPointerException`到调用者。其他任何情况下，需要发送错误状态的时候应该发送`onError`的信令(当然在调用`onSubscribe`之后)|
| [:注解:](#1.9 "1.9 explained") | *这个规则的目的是确保 `onSubscribe`在发送任何其他信令前发送, 所以可以确保当订阅者收到信令后，所有的初始化逻辑可以在这里执行。而且`onSubscribe` 只能被执行一次, [参考 [2.12](#2.12)]. 如果提供的订阅者为空，除了抛出 `java.lang.NullPointerException`的异常，那么没有什么可以发送的. 可能的场景: 一个有状态的发布者可能会由于底层资源不足，或者被耗尽，或者在[terminal state终止状态](#term_terminal-state)等原因，处在超负载运行的状态 .* |
| <a name="1.10">10</a>     | `Publisher.subscribe`可能会被调用多次，但是确保每次调用的`订阅者 Subscriber` 是不同的 [查看 [2.12](#2.12)].
|
| [:注解:](#1.10 "1.10 explained") | *这条规则的目的是让`subscrie`的调用者了解一个`发布者`和一个`订阅者`之间不能多次连接。而且订阅这个动作可以被调用多次* |
| <a name="1.11">11</a>     | A `Publisher` MAY support multiple `Subscriber`s and decides whether each `Subscription` is unicast or multicast. 一个`发布者`可以支持多个`订阅者`，而且决定每个`订阅`是`单播 unicast`还是`多播 multicase` |
| [:注解:](#1.11 "1.11 explained") | *The intent of this rule is to give Publisher implementations the flexibility to decide how many, if any, Subscribers they will support, and how elements are going to be distributed.这条规则的目的是给`发布者`的实现一个灵活的选择，让它决定可以支持多少订阅者，多少元素会被发送* |

#### 2. 订阅者 Subscriber ([Code](https://github.com/reactive-streams/reactive-streams-jvm/blob/v1.0.0/api/src/main/java/org/reactivestreams/Subscriber.java))

```java
public interface Subscriber<T> {
    public void onSubscribe(Subscription s);
    public void onNext(T t);
    public void onError(Throwable t);
    public void onComplete();
}
````

| 编号                        | 规则                                                                                                   |
| ------------------------- | ------------------------------------------------------------------------------------------------------ |
| <a name="2.1">1</a>       | 一个`订阅者`必须发送`Subscription.request(long n)`的信令才能收到`onNext`信令|
| [:注解:](#2.1 "2.1 explained") | * 这条规则的目的是确立，什么时候去请求订阅，多少数据将能收到，这个是`订阅者`的责任。* |
| <a name="2.2">2</a>       |  如果一个`订阅者`延缓或者挂起它的处理信令的过程，那么它会负面的影响到`发送者`的响应能力,所以他们之间推荐的方式是使用异步推送信令。 |
| [:注解:](#2.2 "2.2 explained") | * 这条规则的目的是订阅者必须是 [not obstruct 不能阻塞](#term_non-obstructing)`订阅者`的执行。换而言之, `订阅者`不能让`发布者`处在CPU饥饿状态 * |
| <a name="2.3">3</a>       |  `Subscriber.onComplete()` 和 `Subscriber.onError(Throwable t)` 方法里不能在调用任何在`订阅者`和`发布者`其他任何方法|
| [:注解:](#2.3 "2.3 explained") | * 这条规则的目的是在处理完成信令的时候，阻止在`订阅者`和`订阅`和`发布者`之间循环调用和产生竞争条件(race-conditions)* |
| <a name="2.4">4</a>       |  当收到`Subscriber.onComplete()` 和 `Subscriber.onError(Throwable t)`信令的时候必须认为订阅已经取消|
| [:注解:](#2.4 "2.4 explained") | * 这个规则的目的是确保订阅者尊重发布者的[terminal state 终止](#term_terminal-state)信令,也就是说当收到`onComplete`或`onError`信令后，订阅就不再有效了。* |
| <a name="2.5">5</a>       |  当一个订阅者应已经有一个活跃的订阅了，那么对于这个指定的订阅再次调用订阅者的`onSubscribe`，那么必须需要调用指定的订阅上的`Subscription.cancel()`方法来取消订阅|
| [:注解:](#2.5 "2.5 explained") | * 这个规则的目的是阻止两个或者多个分离的发布者可以与同一个订阅者交互。强制执行这个规则的目的是阻止资源泄露，因为额外的订阅会被取消。* |
| <a name="2.6">6</a>       | 当订阅不需要的时候，订阅者必须要调用`Subscription.cancel`|
| [:注解:](#2.6 "2.6 explained") | *这条规则的目的是建立这么个约定，当不需要某个订阅Subscription的时候，不能就直接抛弃它。需要调用订阅的cancel()方法,这样的话订阅所占用的资源可以有机会安全及时的被释放或者回收。一个简单的例子就是，当一个订阅仅仅需要订阅其中的一些它关心的数据的时候，当它受到这个数据的时候，就可以调用cancel方法取消这个订阅了。* |
| <a name="2.7">7</a>       | 一个订阅者必须明确指出，它的`订阅 subscription` 的方法必须要在同一个线程中执行或者遵循 [external synchronization 外部同步](#term_ext_sync). 的规则|
| [:注解:](#2.7 "2.7 explained") | *.这条规则的目的是明确当一个订阅者并发的或者在2个以上的线程中使用`订阅 Subscription` 的时候，必须要遵守[external synchronization 外部同步](#term_ext_sync)的规则* |
| <a name="2.8">8</a>       |  当调用 `Subscription.cancel()` 之后，如果仍然还有请求的元素还未被发送完毕[查看 [3.12](#3.12)]，订阅者还需要注意的是，它还可能会受到一个或者多个`onNext`信令。 由于`Subscription.cancel()` 不能保证立即执行底层的清理动作 |
| [:注解:](#2.8 "2.8 explained") | * 这个规则的目的是告知这种情况也是存在的，就是调用canel()方法后，对于发布者而言不是立即生效，而是可能会有延迟* |
| <a name="2.9">9</a>       |  一个订阅者必须随时准备接受`onComplete`信令，无论它有没有调用`Subscription.request(long n)|
| [:注解:](#2.9 "2.9 explained") | *这个规则的目的是明确这样的情况，完成`onComplete`信令和请求数据流没有关系，即数据流可以更早的完成。避免必须通过`poll 拉`的方式才可以完成* |
| <a name="2.10">10</a>     |  一个订阅者必须随时准备接受`onError`信令，无论它有没有调用`Subscription.request(long n)|
| [:注解:](#2.10 "2.10 explained") | *这个规则的目的是明确这样的情况，完成`onComplete`信令和请求数据流没有关系，即数据流可以更早的完成。避免订阅者必须通过`poll 拉`的方式才可以知道这个发布者已经发生错误了** |
| <a name="2.11">11</a>     |  一个订阅者必须要确保调用它的信令方法必须要 `happen-before` 分别处理它的信令之前。比如订阅者必须要正确的把信令送到它的处理逻辑里|
| [:注解:](#2.11 "2.11 explained") | *这条规则的目的是确保，订阅者的实现者的职责是确保异步的处理它的信令也是线程安全的。 查看 [JMM java内存模型，章节17.4.5中的定义Happens-Before ](https://docs.oracle.com/javase/specs/jls/se8/html/jls-17.html#jls-17.4.5).* |
| <a name="2.12">12</a>     | `Subscriber.onSubscribe` 在给定的一个`Subscriber`(根据对象比较)，最多只能调用一次 |
| [:注解:](#2.12 "2.12 explained") | *这个规则的目的是这样的，相同的`Subscriber`最多只能调用一次，对象比较的规则是使用`a.equals(b)`.* |
| <a name="2.13">13</a>     | 调用`onSubscribe`, `onNext`, `onError` or `onComplete`方法必须要[正常返回 return normally](#term_return_normally),除了传入的参数中有`null`值的时候，这时抛出`java.lang.NullPointerException` 异常。其他情况下，如果需要发送一个错误信令的话，需要调用`订阅Subscription`的cancel()方法。这种情况下，这样的规则是合理的，任何关联`订阅`到一个`订阅者`被认为已经取消了.调用者必须以合适运行环境的方式来提升这个错误条件|
| [:注解:](#2.13 "2.13 explained") | *这条规则的目的是确立`Subscriber 订阅者`方法的语法，而且包括那些是发布者需要做的。«以合适运行环境的方式来提升这个错误条件»意味着可以通过日志记录错误信息，或者确保某个人或者其他可以意识到这种情况，错误不能被发送到有错误的Subscriber * |

#### 3. 订阅 Subscription ([代码](https://github.com/reactive-streams/reactive-streams-jvm/blob/v1.0.0/api/src/main/java/org/reactivestreams/Subscription.java))

```java
public interface Subscription {
    public void request(long n);
    public void cancel();
}
````

| 编号                        | 规则                                                                                                   |
| ------------------------- | ------------------------------------------------------------------------------------------------------ |
| <a name="3.1">1</a>       | `Subscription.request` 和 `Subscription.cancel`必须在`订阅者 Subscriber`的上下文中调用 |
| [:注解:](#3.1 "3.1 explained") | * 这条规则是建立这样的规则，一个订阅是代表了一个订阅者和一个发布者之间的唯一联系[see [2.12](#2.12)].订阅者控制何时请求数据，何时不再需要数据了* |
| <a name="3.2">2</a>       | 订阅必须允许订阅者在`onNext`和`onSubscribe`里面直接同步的调用`Subscription.requst`方法|
| [:注解:](#3.2 "3.2 explained") | *The intent of this rule is to make it clear that implementations of `request` must be reentrant, to avoid stack overflows in the case of mutual recursion between `request` and `onNext` (and eventually `onComplete` / `onError`). This implies that Publishers can be `synchronous`, i.e. signalling `onNext` on the thread which calls `request`. 这条规则的目的是确保实现`request`方法必须可以支持`重入 rentrant`,避免在onNext和request之间相互递归调用，而导致堆栈溢出？？？？* |
| <a name="3.3">3</a>       | `Subscription.request` 必须要在`Publisher` 和 `Subscriber`之间的同步递归调用设置一个上限 . |
| [:注解:](#3.3 "3.3 explained") | * 这个规则的目的是为了补充规则3.2[详见 [3.2](#3.2)]，通过在限制`request`和`onNext`方法的相互递归调用的时候，设置一个上限的方式。来防止递归调用带来的问题. 实现这个规范的推荐是限制这个递归调用的深度为1，目的是为了保护堆栈空间. 一个不合适的例子是，比如不限制递归的方式，可能会带来如下代码 Subscriber.onNext -> Subscription.request -> Subscriber.onNext -> …, 这个方式马上就把堆栈给吹起来了.* |
| <a name="3.4">4</a>       | `Subscription.request` 应当尊重调用者的响应度，即及时返回. |
| [:注解:](#3.4 "3.4 explained") | * 这个规则的目的是为了说明`request`应该是[non-obstructing 非阻塞](#term_non-obstructing) 的方法, 应当尽快的在调用线程中执行完毕，避免重度的计算或者其他可能阻止调用线程执行的代码.* |
| <a name="3.5">5</a>       | `Subscription.cancel` 必须要尊重调用者的响应度，及时返回,必须支持幂等性和线程安全. |
| [:注解:](#3.5 "3.5 explained") | *这个规则的目的是为了说明`cancel`应该是[non-obstructing 非阻塞](#term_non-obstructing) 的方法, 应当尽快的在调用线程中执行完毕，避免重度的计算或者其他可能阻止调用线程执行的代码. 此外，`cancel`允许被调用多次而不会带来调用副作用.* |
| <a name="3.6">6</a>       | `订阅 Subscription` 取消后, 再调用`Subscription.request(long n)` 必须是 [NOPs](#term_nop). |
| [:注解:](#3.6 "3.6 explained") | * 这个规则的目的是在取消订阅和后继再次发送请求更多的数据的时候建立一个因果关系.* |
| <a name="3.7">7</a>       |  `订阅 Subscription` 取消后，再次调用 `Subscription.cancel()` 必须是 [NOPs](#term_nop). |
| [:注解:](#3.7 "3.7 explained") | * 这个规则被 [3.5](#3.5) 取代.* |
| <a name="3.8">8</a>       | 当`订阅` 没有被取消的时候, `Subscription.request(long n)` 方法请求的更多的数据应当需要被产生到订阅者. |
| [:注解:](#3.8 "3.8 explained") | * 这个规则的目的是确保`request`是一个可以附加的动作，并且确保这个`request`的元素能被发布者交付.* |
| <a name="3.9">9</a>       | 当 `订阅` 没有被取消, 当`Subscription.request(long n)` 的参数`n<=0` 必须抛出一个`java.lang.IllegalArgumentException` 的异常。消息原因必须包含对该规则的引用和/或引用完整规则. |
| [:注解:](#3.9 "3.9 explained") | * 这条规则的目的是防止错误的实现继续操作而不引发任何异常。请求负数或0个元素，因为请求是可加的，最有可能是订阅者统计错误的计算结果.* |
| <a name="3.10">10</a>     | 当`订阅` 没有被取消的时候， `Subscription.request(long n)` 可以在这个或者其他的订阅者上同步的调用`onNext`. |
| [:注解:](#3.10 "3.10 explained") | *这个规则的目的是确保可以允许创建同步的发布者. 如发布者可以在调动线程中执行.* |
| <a name="3.11">11</a>     | 当`订阅` 没有被取消的时候，`Subscription.request(long n)` 可以在这个或者其他订阅者上同步的调用`onComplete` 或者 `onError`方法 |
| [:注解:](#3.11 "3.11 explained") | *这个规则的目的是确保可以允许创建同步的发布者. 如发布者可以在调动线程中执行.* |
| <a name="3.12">12</a>     |当`订阅`没有被取消的时候, 使用`Subscription.cancel()` 方法来告知发布者最终停止发送数据给订阅者. 这个动作动作不要求立即对订阅生效. |
| [:注解:](#3.12 "3.12 explained") | *这条规则的目的是建立这样的期望，取消一个订阅最终会被发布者尊重，但是响应这个取消动作可能需要花些时间。* |
| <a name="3.13">13</a>     | 当订阅没有被取消的时候，`Subscription.cancel()` 必须要求发布者最终删除和它关联的订阅者|
| [:注解:](#3.13 "3.13 explained") | *这条规则的目的是确保当订阅者不在有效的时候，可以被合适地垃圾回收. 使用相同已经取消的订阅者，重新订阅的方式不被鼓励[详见 [2.12](#2.12)], 但是在这个规范里不允许这么做，如果这么做的话需要单独的存储原来已经取消的订阅者。这个明显不合适。* |
| <a name="3.14">14</a>     |当订阅没有被取消时候，调用`Subscription.cancel`,这个时候如果没有其他的订阅在这个时刻 (m,mm,hhhhhhhhh [详见 [1.9](#1.9)])存在的话，可能会引起发布者(如果这个发布者是有状态的)进入停止状态. |
| [:注解:](#3.14 "3.14 explained") | *这条规则的目的是允许发布者在新的订阅者的`onSubscribe`之后发送`onComplete`或者`onError`，这个作为当一个已经存在的订阅者发出一个取消信令的时候，允许发布者有机会发布onCompete或者onError信令. The intent of this rule is to allow for Publishers to signal `onComplete` or `onError` following `onSubscribe` for new Subscribers in response to a cancellation signal from an existing Subscriber.* |
| <a name="3.15">15</a>     | 调用 `Subscription.cancel` 必须 [正常返回 return normally](#term_return_normally). |
| [:注解:](#3.15 "3.15 explained") | *这个规则的目的是不允许本规范的实现者在`cancel`方法被调用的时候抛出异常.* |
| <a name="3.16">16</a>     | 调用 `Subscription.request` 必须 [正常返回return normally](#term_return_normally). |
| [:注解:](#3.16 "3.16 explained") | *这个规则的目的是不允许本规范的实现者在`request`方法被调用的时候抛出异常.* |
| <a name="3.17">17</a>     | 一个订阅必须支持无限次数的调用`request`,必须要支持2^63-1 (`java.lang.Long.MAX_VALUE`)以上次数。比Long.MAX_VALUE更大的意味着或者表示发布者是无边界的 . |
| [:注解:](#3.17 "3.17 explained") | *这个规则的目的是规定，订阅者可以请求无限个元素，任意次数的调用request方法.但是由于局限于目前的硬件能力，即使一个纳秒nanosecond发送一个元素，也要花费大约292年才能完成2^63-1个元素.* |

一个订阅是链接一个发布者和一个订阅者的唯一桥梁，也仅仅存在它们两之间，让它们之间可以交换数据。这就是为什么`subscribe()`方法不会返回创建的Subscription对象而是返回void。订阅仅仅通过订阅者的onSubscribe回调函数传入。


#### 4.处理器 Processor ([代码](https://github.com/reactive-streams/reactive-streams-jvm/blob/v1.0.0/api/src/main/java/org/reactivestreams/Processor.java))

```java
public interface Processor<T, R> extends Subscriber<T>, Publisher<R> {
}
````

| 编号                       | 规则                                                                                                   |
| ------------------------ | ------------------------------------------------------------------------------------------------------ |
| <a name="4.1">1</a>      | 一个`处理器 Processor` 代表了一个处理阶段,它同时包含了一个`订阅者`和`发布者`,必须同时遵循两者的规范|
| [:注解:](#4.1 "4.1 explained") | *这个规则的目的是规范`处理器`的行为规范应该同时遵循`订阅者`和`发布者`的规范* |
| <a name="4.2">2</a>      | 一个`处理器`可能选择恢复`onError`信令.如果这么做的时候，必须要考虑到`订阅`已经被取消。否则它必须立即传递`onError`信令到订阅者 |
| [:注解:](#4.2 "4.2 explained") | *这个规则的目的是为了告知实现这个规范可能不仅仅做一个简单的转换,可以做的更加复杂* |


虽然没有强制，但是取消一个`处理器`的上游订阅是一个好的做法。当最后的订阅者取消它的订阅时候，让取消信令传递到上游.

### 同步处理  vs 异步处理  ###

The Reactive Streams API prescribes that all processing of elements (`onNext`) or termination signals (`onError`, `onComplete`) MUST NOT *block* the `Publisher`. However, each of the `on*` handlers can process the events synchronously or asynchronously.

Reactive Streams API 规定所有处理`onNext`传入的元素或者处理终止信令(`onError`, `onComplete`)的时候，必须不能阻塞住发布者。然而每一个`on*`开头的处理器可以同步或者异步处理信令。

参考下如下的例子:

```
nioSelectorThreadOrigin map(f) filter(p) consumeTo(toNioSelectorOutput)
```

这里有异步的源和异步的目的地. 我们假设源和目的地都是`selector event loops`.  `Subscription.request(n)` 方法必须要串接起目的地到源. 现在就剩下看规范的实现者选择如何实现它.

如下的示意表示一种手段，使用管道符号 `|` 表示异步的边界(队列或者调度器), `R#` 表示资源 (可能是线程).

```
nioSelectorThreadOrigin | map(f) | filter(p) | consumeTo(toNioSelectorOutput)
-------------- R1 ----  | - R2 - | -- R3 --- | ---------- R4 ----------------
```

In this example each of the 3 consumers, `map`, `filter` and `consumeTo` asynchronously schedule the work. It could be on the same event loop (trampoline), separate threads, whatever.
在这个例子里，这三个消费者`map`, `filter` 和 `consumeTo`异步地执行工作。它们可以在一个`事件循环 event loop `里,或者单独的线程里.

```
nioSelectorThreadOrigin map(f) filter(p) | consumeTo(toNioSelectorOutput)
------------------- R1 ----------------- | ---------- R2 ----------------
```


在这个例子里，仅仅最后一步是异步运行的。运行在`NioSelectorOutput event loop`里。 `map` 和 `filter` 两步都是在原来同一个R1线程中运行。
或者可以融合`map` 和 `filter`和`consumeTo`到一个资源中运行,如下所示:

```
nioSelectorThreadOrigin | map(f) filter(p) consumeTo(toNioSelectorOutput)
--------- R1 ---------- | ------------------ R2 -------------------------
```


上面的这些流转方式都是典型的"异步流".它们有自己的定位，每种方式都有不同的折衷，如性能和实现复杂度等。

Reactive Streams规范允许灵活管理资源以及调度策略.在流中混合异步同步的处理数据，流包括各种形式的，如非阻塞、异步、动态推-拉。


为了允许完全异步的实现这些API,这些参与者包括`Publisher`/`Subscription`/`Subscriber`/`Processor`里面定义的所有方法全部返回void.

### 订阅者控制的队列边界 Subscriber controlled queue bounds ###


一个重要的底层设计的原则是所有的缓存大小都是有限制的，而且这些边界必须让订阅者知情并且控制. 这些边界被表达成术语*元素个数 element count* (通常会被转化为onNext的调用次数). 任何试图去实现支持无边界的流(尤其是高吐出量的流)需要强制执行来避免内存溢出和约束正常情况下资源使用。


由于背压在规范里被强制使用，所以无边界的缓存可以被避免。通常来讲,唯一可能出现无边界的队列的时候是，发布者端发送的数据率远超过接收端一段时间。但是这种情况被背压给控制住了。

Queue bounds can be controlled by a subscriber signaling demand for the appropriate number of elements. At any point in time the subscriber knows:
队列的边界可以被订阅者发送信令请求合适数量的数据来控制。订阅者在任意时间点都知道：
 - 请求发送的元素的数量:`P` 
 - 已经被处理的元素的数:`N`

Then the maximum number of elements that may arrive—until more demand is signaled to the Publisher—is `P - N`. In the case that the subscriber also knows the number of elements B in its input buffer then this bound can be refined to `P - B - N`.
然而，直到更多的请求发送到发送者前，最大到达的元素数量是`P-N`.在这里订阅者也知道多少元素B在它的缓存里，所以这里的边界值会变为`P-B-N`.

这些边界值必须被发布者遵守，不管是否数据源是否被背压或者不是。当产生元素的数据源不能被影响或者控制时候，比如时钟刻度的运行、鼠标的移动等。这个时候发布者必须要选择去缓存或者丢弃元素而保障边界不被超过.
These bounds must be respected by a publisher independent of whether the source it represents can be backpressured or not. In the case of sources whose production rate cannot be influenced—for example clock ticks or mouse movement—the publisher must choose to either buffer or drop elements to obey the imposed bounds.

Subscribers signaling a demand for one element after the reception of an element effectively implement a Stop-and-Wait protocol where the demand signal is equivalent to acknowledgement. By providing demand for multiple elements the cost of acknowledgement is amortized. It is worth noting that the subscriber is allowed to signal demand at any point in time, allowing it to avoid unnecessary delays between the publisher and the subscriber (i.e. keeping its input buffer filled without having to wait for full round-trips).
订阅者在接受一个有效的元素(实现了停止并且等待的协议(Stop-and_Wait protocol))后发送一个请求，这时这个请求等同于应答。通过提供请求更多元素的方式，应答的开销可以被分摊。值得关注的是订阅者允许在任意时间点发送请求，允许避免在发布者和订阅者之间没有必要的延迟（比如保持输入缓存被充满，而无需等待一个全程的来回）。
## 法律信息

这个项目是来自Kaazing, Lightbend, Netflix, Pivotal, Red Hat, Twitter等公司的一个协作项目.本项目的代码提供给公众免费试用，是为了给参与者构建一个兼容性的实现.更多的细节请参考`COPYING`
This project is a collaboration between engineers from Kaazing, Lightbend, Netflix, Pivotal, Red Hat, Twitter and many others. The code is offered to the Public Domain in order to allow free use by interested parties who want to create compatible implementations. For details see `COPYING`.

<p xmlns:dct="http://purl.org/dc/terms/" xmlns:vcard="http://www.w3.org/2001/vcard-rdf/3.0#">
  <a rel="license" href="http://creativecommons.org/publicdomain/zero/1.0/">
    <img src="http://i.creativecommons.org/p/zero/1.0/88x31.png" style="border-style: none;" alt="CC0" />
  </a>
  <br />
  在法律允许的范围内,
  <a rel="dct:publisher" href="http://www.reactive-streams.org/">
    <span property="dct:title">Reactive Streams Special Interest Group</span></a>
  放弃了对
  <span property="dct:title">Reactive Streams JVM</span>的版权以及其他相关的权利.
本工作从<span property="vcard:Country" datatype="dct:ISO3166" content="US" about="http://www.reactive-streams.org/">美国</span>发布.
</p>





  