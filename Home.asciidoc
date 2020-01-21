:toc: macro
:toc-title:
:toclevels: 99

# Onboarding

toc::[]

## Prerequisites
1. Node 10.X
2. npm 6.4.X

## Onboarding steps
#### 1.  Define subject and schema which is your contract between producer and consumer.
Name your subject carefully as schema can change overtime for a subject but once people/apps start producing/consuming over your subject, it would become a real pain to change the subject name and expecting everyone to do so on their end simulateneously. We do maintain schema versions and every schema change is supposed to be backward compatible. So schema updates are still relatively easier to propagate.
```js
const schema = {
  type: 'record',
  name: 'DemoMessage',
  namespace: 'com.expedia.gco.vap.event.model.v1.NodeJSDemoEvent',
  fields: [
    {
      name: 'id',
      type: 'string',
    },
    {
      name: 'amount',
      type: 'double',
    },
    {
      name: 'region',
      type: 'string',
    },
  ],
};
```

#### 2. Register schema
Register the above finalised schema against event on on-boarding service. Please follow this [confluence doc](https://confluence.expedia.biz/display/ContactCenter/Event+On-boarding+Service) for the same.
</br>**Please note**
1. Schema can be registered by either producer or consumer as its simply a contract only once. Once registered, anyone can reuse that schema who wishes to either produce or consume events for that subject
2. Schema for a particular topic is cached with first incoming event and schema, if updated, would not be reflected in the application till application is restarted. Else, you would have to wait till next deployment.
#### 3. Install `vap-eventing-node-library` dependency

`npm install vap-eventing-node-library`

#### 4. Create logger class. This logger class should have withIdentifier method.  
```js
class Logger {
  withIdentifier(identifier) {
    ...
  }
}
```
This identifier method should return any logger (it could be either console, file or Kinesis logger) which in turn should support `error` and `info` level logging.
This is how SDK would use logger passed by client app
```js
// clientAppLogger is logger instance passed by client app
this.log = clientAppLogger.withIdentifier('vap_eventing_library');
this.log.error('info logs in sdk');
this.log.info('error logs in sdk');
```
> Please note: Most of your Node applications already have this logger class, so we should be good. But if you are not able to find the logs, make sure your logger satisfies the requirements.


#### 5. Code for producing events (Kafka-node implementation) (To produce events for apps hosted on lambda as well as ECS containers).

Here, one really important thing to consider is the `key` that you would pass while publishing your event. This key dictates whether your events would be ordered or not. All the events with same key end up on the same partition and hence their sequence is ensured. But sequencing between events with different keys won't be ensured as they might end up on different partitions

```js
const EventingPlatformClient = require('vap-eventing-node-library');
const clientLogger = require('./logger');

const logger = clientLogger.withIdentifier('produce.event');

/**
  * @param environmentName - DEV/LAB/INT/PROD
  * @param logger - Logger
  * @param options - Producer options
  * @param {Number} [options.requireAcks] Configuration for when to consider a message as acknowledged. Default Configuration is 1.
  *       <li>0 = No ack required</li>
  *       <li>1 = Leader ack required</li>
  *       <li>-1 = All in sync replicas ack required</li>
  *  @param {Number} [options.ackTimeoutMs] The amount of time in milliseconds to wait for all acks before considering the message as errored. Default Configuration is 1000
**/
const producer = await EventingPlatformClient.getEventPublisher(environmentName, clientLogger, options);

await producer.publish(event, 'key', message); // Pass key to produce ordered messages. Pass it as undefined if messages are to be sent unordered.
this.logger.info("Event has been published");
```

#### 6. [Deprecated] Code for consuming events (Kafka-node implementation) (To consume events for ECS apps)

> Note: It has been deprecated. Use [vap-eventing-platform-nodejs-sdk](https://github.expedia.biz/ECP/vap-eventing-platform-nodejs-sdk/wiki/Onboarding) instead

Here, one really important thing to consider is the consumer group. You need to make sure, all instances of your application use the same consumer group. For eg. `app-name-environment` is one way of setting your consumer group. <br>
Also, one more thing to note is that you can listen to multiple subjects. In the event payload, you would have topic as one of the field which is your subject appended wit environment name. Based on this value, you can set your pipeline to process events from different subjects.

```js
const EventingPlatformClient = require('vap-eventing-node-library');
const clientLogger = require('./logger');

const logger = clientLogger.withIdentifier('consume.event');

// Supported environments - DEV/LAB/INT/PROD
const consumer = await EventingPlatformClient
    .subscribe(consumerGroup,
                environmentName,
                clientLogger,
                subjectArray,
                (event) => { this.logger.info(`Event received: ${event}`); });
```

#### 7. Provide access to secret manager
Since, SDK talks to domain service and kafka brokers on your behalf, it needs to access credentials to access these resources. <br>
These credentials are stored in secret manager. So your application needs to have access to this resource
`arn:aws:secretsmanager:*:*:secret:gco/ccp/gco-vap-analytics-framework-sdk-*` as well as allowed to perform action `secretsmanager:GetSecretValue`

#### 8. Looking out for event logs
Once your app is deployed, you can see your logs on splunk using query `index=app app="your-app-name"`. <br>
Also, when running locally, you can see the logs along with your regular app logs


## Reference PRs
[Voyager Next](https://github.expedia.biz/ECP/voyager-next/pull/838)
