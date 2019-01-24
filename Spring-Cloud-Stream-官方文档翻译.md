## 内容和类型转换

### 自定以邮件类型
除了Spring Cloud Stream提供的类型转换之外，我们还可以自定义类型转换。自定义类型转换允许你以各种自定义格式发送和接收数据，并且可以将自定义格式于特定的contentTypes进行关联。Spring Cloud Stream将org.springframework.messaging.converter.MessageConverter所有bean注册成开箱即用的自定义消息转换器。<br/>
为了让你的消息转换器能够满足特定的content-type和目标类（输入和输出），需要继承org.springframework.messaging.converter.AbstractMessageConverter。对于使用@StreamListener转换的情况，使用继承org.springframework.messaging.converter.MessageConverter的消息转换器就可以了。<br/>
下面是在Spring Cloud Stream应用程序种创建消息转换器Bean（内容类型位application/bar）的示例。<br/>

```
@EnableBinding(Sink.class)
@SpringBootApplication
public static class SinkApplication {
  ...
    @Bean
    public MessageConverter customMessageConverter() {
        return new MyCustomMessageConverter();
    }

    public class MyCustomMessageConverter extends AbstractMessageConverter {

        public MyCustomMessageConverter() {
            super(new MimeType("application", "bar"));
        }

        @Override
        protected boolean supports(Class<?> clazz) {
            return (Bar.class == clazz);
        }

        @Override
        protected Object convertFromInternal(Message<?> message, Class<?> targetClass, Object conversionHint) {
            Object payload = message.getPayload();
            return (payload instanceof Bar ? payload : new Bar((byte[]) payload));
        }
    }
```

# @StreamListener和讯息转换
@StreamListener注释提供了一种不需要指定转换类型的方便的转换传入消息的方式。在调用@StreamListener注释的方法的时候，入股偶传入了要求类型转换的参数，将自动进行类型转换。例如，让我们看一个内容为{"greeting":"Hello,world"}的String消息，输入通道上的请求头信息为application/json。让我们来看一看消费消息的应用程序如下：

```
public class GreetingMessage {

    String greeting;

    public String getGreeting() {
        return greeting;
    }

    public void setGreeting(String greeting) {
        this.greeting = greeting;
    }
}

@EnableBinding(Sink.class)
@EnableAutoConfiguration
public static class GreetingSink {

    @StreamListener(Sink.INPUT)
    public void receive(Greeting greeting) {
        // handle Greeting
    }
}
```
这个方法的参数将根据json的属性字段进行自动的填充。

# 7 Schema进化支持
 Spring Cloud Stream通过他的spring-cloud-stream-schema模块为基于模式的消息转换器提供支持。当前，支持基于模式的开箱即用的消息转换器的序列化格式仅仅有Apache Avro,将来的版本将会有更多的格式被添加。

## 7.1 Apache Avro消息转换器
 spring-cloud-stream-schema模块包含了两种可用于Apache Avro序列化的消息转换器。
 

 - 使用序列化/反序列化对象的类信息的转换器, 或具有启动时已知位置的架构的转换器；
 - 转换器使用在运行时确定的模式注册表，并且随着域对象的发展动态地注册新模式；

## 7.2 具有Schema支持的转换器
AvroSchemaMessageConverter支持使用预定义的Schema信息或者在类中可用的Schema信息来进行序列化和反序列化。如果转换的目标类是GenericRecord，则必须设置Schema。<br/>
针对他的使用，你可以简单地将其添加到应用上下文中，可以任意指定一个或者多个MimeType和他进行关联。默认的MimeType为application/avro。<br/>
下面是在Sink应用程序中注册Apache Avro MessageConverterd的示例，这个示例没有用到预定义的Schema。<br/>

```
@EnableBinding(Sink.class)
@SpringBootApplication
public static class SinkApplication {

    ...

    @Bean
    public MessageConverter userMessageConverter() {
        return new AvroSchemaMessageConverter(MimeType.valueOf("avro/bytes"));
    }
}
```
相应地，这儿有一个例子展示使用预定义Schema注册的转换器，可以在类路径中找到：<br/>

```
@EnableBinding(Sink.class)
@SpringBootApplication
public static class SinkApplication {

    ...

    @Bean
    public MessageConverter userMessageConverter() {
        AvroSchemaMessageConverter converter = new AvroSchemaMessageConverter(MimeType.valueOf("avro/bytes"));
        converter.setSchemaLocation(new ClassPathResource("schemas/User.avro"));
        return converter;
    }
}
```
为了理解Schema注册表客户端转换器，我们将首先描述Schema注册表支持。<br/>
## 7.3 Schema注册表支持
大多数序列化模型，特定是针对跨平台和语言的，依赖于二进制数据的序列化。为了序列化数据然后解释他，发送方和接收方都必须能够使用处理二进制数据的Schema。在某些情况下，可以从序列化的有效载荷类型或者放序列化的目标类型中推断出Schema,但是在大多数情况下，应用程序可以从描述二进制数据格式的显示Schema中受益。Schema注册表允许使用文本格式存储Schema信息，并且需要以二进制形式发送和接收数据的应用程序使用这个信息。一个Schema可以作为原组引用，他由以下的部分组成：

 - 作为Schema逻辑名称的主题；
 - Schema版本；
 - 描述数据二进制格式的Schema格式；

## 7.4 Schema注册服务器
Spring Cloud Stream提供了一个Schema注册表的服务端实现。为了使用他，我们可以在我们的应用程序中添加spring-cloud-stream-schema-server依赖，并在Application类上面添加@EnableSchemaRegistryServer注释，添加Schema注册表服务端的REST控制器到应用中。@EnableSchemaRegistryServer注释和SpringBoot Web程序一起使用，并且服务的监听端口由server.port设置。<br/>
spring.cloud.stream.schema.server.path设置能够用来控制Schema服务端的根路径（特别是潜入到其他应用的时候）。<br/>
spring.cloud.stream.schema.server.allowSchemaDeletion的布尔设置能够删除Schema。默认情况下，这个属性的值是false。<br/>
Schema注册表服务端使用关系数据库来存储Schema。默认情况下，这里使用的是一个嵌入式的数据库。你可以使用Spring Boot SQL数据库和JDBC配置项来自定义Schema存储。<br/>
启用Schema注册表的SpringBoot应用程序如下：<br/>

```
@SpringBootApplication
@EnableSchemaRegistryServer
public class SchemaRegistryServerApplication {
    public static void main(String[] args) {
        SpringApplication.run(SchemaRegistryServerApplication.class, args);
    }
}
```
### 7.4.1 Schema注册器服务端API
Schema注册器服务端API注册项如下:
**POST/**
注册一个新的Schema。
接受包含以下属性的JSON数据：

 - subject Schema的主题。
 - format Schema的格式。
 - definition Schema的定义。

响应是以JSON格式的schema对象，这个对象包含以下属性：

 - id schema的id；
 - subject schema的主题；
 - version schema的版本；
 - definition schema的定义；

**GET/{subject}/{format}/{version}**
通过subject、format和version来检索一个已经存在的schema。
响应是一个JSON格式的schema对象，这个对象包含以下属性：

 - id schema的id；
 - subject schema的主题；
 - format schema的格式；
 - version schema的版本；
 - definition schema的定义；
 
 **GET/{subject}/{format}**
 
## 7.5 Schema 注册表客户端
于Schema服务端相对应的客户端的接口是SchemaRegistryClient接口，具体的结构如下：
```
public interface SchemaRegistryClient {

	SchemaRegistrationResponse register(String subject, String format, String schema);

	String fetch(SchemaReference schemaReference);

	String fetch(Integer id);

}
```
Spring Cloud Stream提供了开箱即用的实现，用于和自己的schema服务端与Confluent Schema注册表交互。<br/>
我们可以在SpringBoot应用中添加@EnableSchemaRegistryClient注释来让这个应用是schema注册表的客户端，示例如下：<br/>
```
@EnableBinding(Sink.class)
@SpringBootApplication
@EnableSchemaRegistryClient
public static class AvroSinkApplication {
    ...
}
```

*注意：默认转换器被优化不仅仅用来还缓存来自远程服务端的schemas也包括比较费事的parse()和toString()函数。因此，它使用不缓
存响应的DefaultSchemaRegistryClient。如果你想要在你得代码中直接使用这个客户端，你可以请求一个缓存响应的bean被创建。
为此，只需将属性spring.cloud.stream.schemaRegistryClient.cached=true添加到应用程序属性中即可。*

### 7.5.1 Schema注册表客户端属性
Schema注册表客户端支持以下属性：<br/>

- spring.cloud.stream.schemaRegistryClient.endpoint schema-server的位置，这个属性用一个完整的URL来进行设置，包括协议类型、
端口和路径信息。这个属性的默认值是：http://localhost:8990/；
- spring.cloud.stream.schemaRegistryClient.cached 客户端是否应该缓存服务端的响应。通常被设置成false,因为缓存发生在消息转换器当中。
使用schema注册表客户端的客户应该将此项设置成true。默认值为true。

## 7.6 Avro Schema注册表客户端消息转换器
对于在应用上下文中注册了SchemaRegistryClient bean的Spring Boot应用，Spring Cloud Stream将自动配置一个使用schema注册表客户端来进行
schema管理的Apache Avro消息转换器。这简化了schema演进，因为接收消息的应用程序能够很容易到达和自己的读模式的schema对应的写模式的schema。<br/>
针对出站的消息，如果这个channel的内容的类型被设置成application/*+avro，MessageConverter将被激活。例如：
```
spring.cloud.stream.bindings.output.contentType=application/*+avro
```
在出战转换期间，消息转换器将尝试基于出战消息的类型推断出schema,并基于载荷类型，使用SchemaRegistryClient将其注册到主题。如果已经找到一个完全相同的schema，那么
他的引用将被检索出来。如果没有，这个schema将被注册并且提供一个新的版本号。该消息将使用application/[prefix].[subject].v[version]+avro的contentType头发送，其中prefix是可配置的，并且从有效载荷类型推导出subject。<br/>
例如，一个User类型的消息作为一个带有application/vnd.user.v2+avro内容类型的二进制负载被发送，在这种情况下，"user"是subject,2是这个版本号。<br/>
当收到消息的时候，消息转换器将从收到的消息的中头部信息推断出schema引用并且将尽量检索他。这个schema将被作为写模式的schema用在反序列化过程中。

### 7.6.1 Avro Schema注册表信息转换器属性
如果你已经通过设置spring.cloud.stream.bindings.output.contentType=application/*+avro启动了基于Avro Schema注册表的客户端，你可以通过以下属性来控制注册表的特性。<br/>
* spring.cloud.stream.schema.avro.dynamicSchemaGenerationEnabled 如果你想要转换器从POJO推断出Schema，则开启这个属性。默认值为false。
* spring.cloud.stream.schema.avro.readerSchema Avro通过查看读模式的schema和写模式的schema来比较schema的版本，可以查看Avro文档来获取更多的信息。如果设置，这将覆盖schema服务端所有的查找，本地地schema也将作为读模式的schema。默认值为null。
* spring.cloud.stream.schema.avro.schemaLocations 使用Schema服务器注册此属性中列出的任何.avsc文件。默认值为empty。
* spring.cloud.stream.schema.avro.prefix 这个prefix被用在Content-Type头信息中，默认值为vnd。
## 7.7 Schema注册和解析
为了更好地理解Spring Cloud Stream是怎样地注册和解析新的schema，和Avro schema比较器特点地使用，我们将提供两个单独地子部分。一个用于注册，一个用于schema解析。

### 7.7.1 Schema注册过程（序列化）
注册过程的第一步是从通过channel发送的载荷中提取schema。Avro类型，例如：SpecificRecord或者GenericRecord已经包含了一个schema,这种类型可以从实例中立即检索出来。针对POJO，当spring.cloud.stream.schema.avro.dynamicSchemaGenerationEnabled属性被设置成true，将会推断出一个schema。<br/>
一旦获得了schema,转换器将从服务端加载元数据。首先查询本地缓存，如果没有发现本地缓存，他将提交数据到使用版本信息进行回复的服务端。为了避免每个需要序列化的新消息查询schema服务端的开销，转换器将总是缓存这个结果。<br/>
伴随着schema版本信息，这个转换器设置contentType的头信息来携带这个版本信息，例如：application/vnd.user.v1+avro。

### 7.7.2 Schema解析过程（反序列化）
当读取包含版本信息（即，具有上述方案的contentType头信息）的消息的时候，转换器将查询schema服务端，以获取消息的写模式的schema。一旦发现输入消息的正确的schema,他将检索读模式的schema并且用Avro's schema解析支持读取他进去读模式定义。<br/>
*注意：理解读模式的schema(接收消息的应用)和写模式的schema(写消息的应用)之间的区别是很重要的。请花点时间阅读Avro技术文档并且理解这个过程。Spring Cloud Stream总是获取写模式的schema来决定怎样读取一个消息。如果你想要让Acro's schema 演化提供有效的工作，你需要确定读模式的schema已经在你的应用中被恰当设置。*

# 8 应用间通信
## 8.1 连接多个应用实例
虽然Spring Cloud Stream让个人的Spring Boot应用连接到消息系统变得容易，但是Spring Cloud Stream的典型应用场景是创建多应用管道，通过这个管道，微服务应用可以彼此之间发送消息。你可以通过关联相邻应用程序的输入和输出目的地来实现这个场景。<br/>
假设这样一个设计，时间源应用程序发送数据到日志接收应用程序，你可以使用一个被命名为“ticktock”的公共目标来实现应用绑定。<br/>
时间源（拥有被命名为“output”的channel）将设置以下的属性：<br/>
```
spring.cloud.stream.bindings.output.destination=ticktock
```
日志输入应用（拥有被命名为“input”的channel）将拥有以下属性：<br/>
```
spring.cloud.stream.bindings.input.destination=ticktock
```    
## 8.2 实例索引和实例计数
当扩展Spring Cloud Stream应用的时候，每个实例都能够获得其他相同应用实例的数量和实例自己的索引信息。Spring Cloud Stream通过spring.cloud.stream.instanceCount和spring.cloud.stream.instanceIndex属性来实现此功能。例如，如果这里有三个HSDF的应用实例，这三个实例的spring.cloud.stream.instanceCount将被设置成3，并且单个应用实例的spring.cloud.stream.instanceIndex属性将被设置成0，1和2。<br/>
当Spring Cloud Stream 应用通过Spring Cloud Data Flow进行部署的时候，这些属性将自动地设置。当Spring Cloud Stream应用被单独的部署的时候，这些属性必须设置正确。默认情况下spring.cloud.stream.instanceCount被设置1，spring.cloud.stream.instanceIndex被设置成0。<br/>
在扩展场景下，这两个属性配置的正确性对于定位分区是非常重要的，这两个属性总使被具体的binder需要，以确保数据被正确地分配到多个消费者实例。<br/>
## 8.3 分区
### 8.3.1 为分区配置输出绑定
通过设置应用的partitionKeyExpression属性或者partitionKeyExtractorClass属性(注意：这两个属性只能设置一个)与partitionCount属性，可以实现发送分区数据的输出绑定功能。下面是一个有效的典型配置：<br/>
```
spring.cloud.stream.bindings.output.producer.partitionKeyExpression=payload.id
spring.cloud.stream.bindings.output.producer.partitionCount=5
```
基于上面的例子中的配置，数据将通过下面的逻辑被发送到目标分区。<br/>
发送到基于partitionKeyExpression属性的分区输出channel的分区key值被计算出来，这个partitionKeyExpression是一个SpEL表达式，这个分区表达式被估计出来通过出战消息，从而提出分区键。<br/>
如果一个SpEL表达式并不是你需要的，你可以通过设置属性partitionKeyExtractorClass（这属性的类实现了org.springframework.cloud.stream.binder.PartitionKeyExtractorStrategy接口）来计算分区key值。SpEL表达式通常情况下应该是有效的，针对比较复杂的场景，可以使用类继承策略。在使用类继承策略的情况下，属性'partitionKeyExtractorClass' 将被设置成如下形式：<br/>
```
spring.cloud.stream.bindings.output.producer.partitionKeyExtractorClass=com.example.MyKeyExtractor
spring.cloud.stream.bindings.output.producer.partitionCount=5
```
一旦消息的key被计算出来，这个分区选择程序将确定这个目标分区的值在0和partitionCount-1之间。默认情况下，在大多数场景使用key.hashCode() % partitionCount公式计算。这个计算可以在绑定的时候进行定制，也可以通过设置一个SpEL表达式来计算这个key（通过partitionSelectorExpression属性）,或者通过设置partitionSelectorClass属性（这个属性是实现了org.springframework.cloud.stream.binder.PartitionSelectorStrategy接口的类）。<br/>
这个绑定的属性‘partitionSelectorExpression’和‘partitionSelectorClass’类似于上面例子中的属性‘partitionKeyExpression’和‘partitionKeyExtractorClass’。可以为更复杂的场景配置其他属性，具体如下。

### 8.3.2 spring-managed的自定义PartitionKeyExtractorClass实现
在上面的例子中，MyKeyExtractor之类的自定义策略由Spring Cloud Stream直接实例化。这种自定以策略的实现必须被创建成一个bean,为了让Spring能够管理。如下：<br/>
```
@Bean(name="com.example.MyKeyExtractor")
public MyKeyExtractor extractor() {
    return new MyKeyExtractor();
}
```
作为一个Spring的bean，定制策略直接受益于Spring bean的完整的生态圈。<br/>

### 8.3.3 为分区配置输入绑定
通过设置应用的“partitioned”、“instanceIndex”和“instanceCount”属性让输入绑定（拥有被命名为input的channel）接收分区数据。示例如下:<br/>
```
spring.cloud.stream.bindings.input.consumer.partitioned=true
spring.cloud.stream.instanceIndex=3
spring.cloud.stream.instanceCount=5
```
“instanceCount”代表了数据需要被分区的应用实例的数量。在多个实例中，“instanceIndex”必须是唯一的，并且位于0和instanceCount-1之间。实例索引帮助每个应用程序从他们获取得数据中来辨别唯一分区（或者，在kafka中，是分区组）。为了确保所有的数据被消费并且应用实例接收互斥的数据集，正确地设置以上属性极其重要。<br/>

# 9 测试
Spring Cloud Stream提供了不需要连接到消息系统来测试你得微服务应用的功能。你能够通过使用spring-cloud-stream-test-support提供的TestSupportBinder来实现这个功能。在你的应用中添加以下依赖：<br/>
```
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-stream-test-support</artifactId>
    <scope>test</scope>
</dependency>
```
*注意：TestSupportBinder使用了Spring Boot的自动配置机制来取代在类路径中被发现的绑定。然而，当添加一个绑定作为依赖的时候，确保test范围。*
TestSupportBinder允许用户和绑定的channel交互，并且检查应用发送和接收消息。<br/>
针对出战消息channel，TestSupportBinder注册一个单独的订阅者并且保留被应用的消息被发送
