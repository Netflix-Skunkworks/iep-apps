/*
 * Copyright 2014-2026 Netflix, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.netflix.iep.archaius

import com.netflix.iep.aws2.AwsClientFactory
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import software.amazon.awssdk.services.dynamodb.DynamoDbClient

import java.time.Duration

class DynamoClientConfigSuite extends FunSuite {

  test("the client made by the app configuration has time limits") {
    val factory = new AwsClientFactory(ConfigFactory.load())
    try {
      val client = factory.getInstance(classOf[DynamoDbClient])
      val settings = client.serviceClientConfiguration().overrideConfiguration()
      assertEquals(settings.apiCallAttemptTimeout().orElse(null), Duration.ofSeconds(10))
      assertEquals(settings.apiCallTimeout().orElse(null), Duration.ofSeconds(30))
    } finally {
      factory.close()
    }
  }
}
