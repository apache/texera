/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.service.util

import org.apache.texera.amber.core.storage.InputLink
import org.apache.texera.amber.core.storage.util.LakeFSStorageClient
import org.apache.texera.common.config.StorageConfig
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Configuration
import software.amazon.awssdk.services.s3.model.GetObjectRequest
import software.amazon.awssdk.services.s3.presigner.S3Presigner
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest

import java.net.URI
import java.time.Duration

/**
  * Makes links to the objects of an S3-compatible store (presigned GETs). It does not ask the
  * store, so it also makes a link to an object that does not exist.
  *
  * @param endpoint the store as the readers of the links reach it: a link only works there
  * @param accessKey the key that signs the links, which must be allowed to read the objects
  * @param lifetime how long a link works, at most 7 days
  */
class ObjectStorePresigner(
    endpoint: String,
    region: String,
    accessKey: String,
    secretKey: String,
    lifetime: Duration
) {

  private val presigner = S3Presigner
    .builder()
    .endpointOverride(URI.create(endpoint))
    .region(Region.of(region))
    .credentialsProvider(
      StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey))
    )
    // <endpoint>/<bucket>/<key>, so that every link points to the endpoint
    .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
    .build()

  /**
    * @param address the object, s3://bucket/key
    */
  def linkTo(address: String): InputLink = {
    if (!address.startsWith("s3://")) {
      throw new IllegalArgumentException(s"Cannot make a link to $address, which is not in S3.")
    }
    val (bucket, key) = LakeFSStorageClient.parsePhysicalAddress(address)
    val signed = presigner.presignGetObject(
      GetObjectPresignRequest
        .builder()
        .signatureDuration(lifetime)
        .getObjectRequest(GetObjectRequest.builder().bucket(bucket).key(key).build())
        .build()
    )
    InputLink(signed.url().toString, signed.expiration().toEpochMilli)
  }
}

object ObjectStorePresigner {

  /** Makes links that computing units read, for the address in `storage.input-links`. */
  def forInputLinks(lifetime: Duration): ObjectStorePresigner =
    new ObjectStorePresigner(
      StorageConfig.inputLinksEndpoint,
      StorageConfig.s3Region,
      StorageConfig.s3Username,
      StorageConfig.s3Password,
      lifetime
    )
}
