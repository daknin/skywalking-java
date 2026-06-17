/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package org.apache.skywalking.apm.plugin.spring.jms;

import jakarta.jms.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.skywalking.apm.agent.core.context.CarrierItem;
import org.apache.skywalking.apm.agent.core.context.ContextCarrier;
import org.apache.skywalking.apm.agent.core.context.ContextManager;
import org.apache.skywalking.apm.agent.core.context.tag.StringTag;
import org.apache.skywalking.apm.agent.core.context.tag.Tags;
import org.apache.skywalking.apm.agent.core.context.trace.AbstractSpan;
import org.apache.skywalking.apm.agent.core.context.trace.SpanLayer;
import org.apache.skywalking.apm.agent.core.plugin.interceptor.enhance.EnhancedInstance;
import org.apache.skywalking.apm.agent.core.plugin.interceptor.enhance.InstanceMethodsAroundInterceptor;
import org.apache.skywalking.apm.agent.core.plugin.interceptor.enhance.MethodInterceptResult;
import org.apache.skywalking.apm.network.trace.component.ComponentsDefine;

import java.lang.reflect.Method;

@Slf4j
public class DoExecuteMethodInterceptor implements InstanceMethodsAroundInterceptor {

    private static final String OPERATION_NAME_PREFIX = "Jms/";
    private static final String OPERATION_NAME_SUFFIX = "/DoExecute";

    @Override
    public void beforeMethod(EnhancedInstance objInst,
                             Method method,
                             Object[] allArguments, Class<?>[] argumentsTypes,
                             MethodInterceptResult result) throws Throwable {
        Message message = (Message) allArguments[1];
        ContextCarrier contextCarrier = buildContextCarrier(message);
        String operationName = buildOperationName(message.getJMSDestination());
        AbstractSpan activeSpan = ContextManager.createEntrySpan(operationName, contextCarrier);

        Destination destination = message.getJMSDestination();

        setSpanAttributes(activeSpan, destination);

//        activeSpan.setComponent(ComponentsDefine.SPRING_ASYNC);
//        ContextManager.extract(contextCarrier);
    }

    /**
     * Build ContextCarrier from message headers
     */
    private ContextCarrier buildContextCarrier(Message message) {
        ContextCarrier contextCarrier = new ContextCarrier();
        CarrierItem next = contextCarrier.items();
        while (next.hasNext()) {
            next = next.next();
            Object propertyValue = safelyGetStringProperty(message, next.getHeadKey());
            if (propertyValue != null) {
                next.setHeadValue(propertyValue.toString());
            }
        }
        return contextCarrier;
    }

    private Object safelyGetStringProperty(Message message, String key) {
        try {
            return message.getStringProperty(key);
        } catch (JMSException e) {
            return null;
        }
    }

    private String buildOperationName(Destination destination) {
        return OPERATION_NAME_PREFIX + destination + OPERATION_NAME_SUFFIX;
    }

    private void setSpanAttributes(AbstractSpan span, Destination destination) {
        String serverUrl = getServerUrl(null);
        Tags.MQ_BROKER.set(span, serverUrl);
        try {
            if (destination instanceof Topic) {
                Tags.MQ_TOPIC.set(span, ((Topic) destination).getTopicName());
            } else if (destination instanceof Queue) {
                Tags.MQ_QUEUE.set(span, ((Queue) destination).getQueueName());
            }
        } catch (JMSException e) {
            log.info("Failed to set MQ_TOPIC or MQ_QUEUE tags", e);
        }
        span.setComponent(ComponentsDefine.JMS_CONSUMER);
        span.setPeer(serverUrl);
        SpanLayer.asMQ(span);
    }

//    private void safelySetTopicTag() {
//        try {
//            Tags.MQ_TOPIC.set(span, ((Topic) destination).getTopicName());
//        } catch (JMSException e) {
//        }
//    }

    @Override
    public Object afterMethod(EnhancedInstance objInst,
                              Method method,
                              Object[] allArguments,
                              Class<?>[] argumentsTypes,
                              Object ret) throws Throwable {
        ContextManager.stopSpan();
        return ret;
    }

    @Override
    public void handleMethodException(EnhancedInstance objInst,
                                      Method method,
                                      Object[] allArguments,
                                      Class<?>[] argumentsTypes,
                                      Throwable t) {
        ContextManager.activeSpan().log(t);
    }

    private String getServerUrl(Session session) {
        return "wmq-ssl:1414";
    }

//    private Map<String>, Function<Session, String>> urlFunctions = Map.of(
//            jakarta.jms.Session.class, session -> getServerUrl(session)
//    );
}
