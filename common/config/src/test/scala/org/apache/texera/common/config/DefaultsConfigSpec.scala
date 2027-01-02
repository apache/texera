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

package org.apache.texera.common.config

import com.typesafe.config.{ConfigException, ConfigFactory}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
  * Spec for [[DefaultsConfig]]. Reading each value forces resolution from default.conf, so a
  * renamed or mistyped key surfaces here as a ConfigException. The `reinit` flag carries a
  * `${?ENV}` override, so its exact-value assertion is guarded.
  */
class DefaultsConfigSpec extends AnyFlatSpec with Matchers {

  private def ifUnset(name: String)(assertion: => Any): Unit =
    if (!sys.env.contains(name) && !sys.props.contains(name)) assertion

  "DefaultsConfig.reinit" should "default the reset-to-defaults flag to false" in {
    ifUnset("CONFIG_SERVICE_ALWAYS_RESET_CONFIGURATIONS_TO_DEFAULT_VALUES")(
      DefaultsConfig.reinit shouldBe false
    )
  }

  // A REGULAR account can run code on the server, so open sign-up has to be a deployment's own
  // choice rather than what it gets by leaving USER_SYS_INVITE_ONLY unset.
  "DefaultsConfig.inviteOnly" should "default to invite-only" in {
    ifUnset("USER_SYS_INVITE_ONLY")(DefaultsConfig.inviteOnly shouldBe true)
  }

  // HOCON also accepts yes/no and on/off, but every reader of the stored row expects true or false:
  // the backend reads anything else as on, and so does the admin card. The spellings are fed in
  // directly because CI never sets USER_SYS_INVITE_ONLY.
  "DefaultsConfig.seedValues" should "seed invite-only as true or false, whatever the spelling" in {
    Seq("off" -> "false", "no" -> "false", "on" -> "true", "yes" -> "true").foreach {
      case (spelling, seeded) =>
        DefaultsConfig
          .seedValues(ConfigFactory.parseString(s"user-sys.invite_only = $spelling"))
          .get("invite_only") shouldBe Some(seeded)
    }
  }

  // default.conf as config-service resolves it, with one leaf overridden the way a `${?ENV}`
  // substitution overrides it: as a string, in whatever spelling the variable used.
  private def seededWith(path: String, spelling: String): Map[String, String] =
    DefaultsConfig.seedValues(
      ConfigFactory
        .parseString(s"$path = $spelling")
        .withFallback(ConfigFactory.parseResources("default.conf"))
        .resolve()
    )

  // The dashboard and the admin page show a sidebar tab only when its row is exactly "true", so
  // GUI_TABS_HUB_ENABLED=on used to hide the Hub tab it meant to show.
  it should "seed every sidebar tab switch and the reset flag as true or false, whatever the spelling" in {
    val tabs = DefaultsConfig.keysUnderSections(Set("gui")).filter(_.endsWith("_enabled"))
    tabs should not be empty
    val resetFlag = "config-service.always-reset-configurations-to-default-values"
    val paths = tabs.map("gui.tabs." + _) + resetFlag
    for {
      path <- paths
      (spelling, seeded) <- Seq("off" -> "false", "no" -> "false", "on" -> "true", "yes" -> "true")
    } withClue(s"$path = $spelling: ") {
      seededWith(path, spelling).get(path.split('.').last) shouldBe Some(seeded)
    }
  }

  // Like USER_SYS_INVITE_ONLY and the reset flag, which are read with getBoolean at startup: a
  // value that is not a boolean stops config-service there, rather than hiding a tab later.
  it should "refuse a value that is not a boolean, rather than seed it" in {
    a[ConfigException.WrongType] should be thrownBy seededWith("gui.tabs.hub_enabled", "maybe")
  }

  "DefaultsConfig.allDefaults" should "flatten default.conf into short-key/value entries" in {
    val defaults = DefaultsConfig.allDefaults
    defaults should not be empty
    // scalar leaves are flattened to their last path segment
    ifUnset("DATASET_SINGLE_FILE_UPLOAD_MAX_SIZE_MIB")(
      defaults.get("dataset_single_file_upload_max_size_mib") shouldBe Some("20")
    )
    ifUnset("GUI_TABS_HUB_ENABLED")(defaults.get("hub_enabled") shouldBe Some("true"))
    // the model block's leaves are `model_`-prefixed to keep short keys unique
    ifUnset("MODEL_SINGLE_FILE_UPLOAD_MAX_SIZE_MIB")(
      defaults.get("model_single_file_upload_max_size_mib") shouldBe Some("2048")
    )
    ifUnset("GUI_TABS_MODELS_ENABLED")(defaults.get("models_enabled") shouldBe Some("false"))
    // the hub's own model flag, distinct from the Your Work one above
    ifUnset("GUI_TABS_MODEL_ENABLED")(defaults.get("model_enabled") shouldBe Some("false"))
    // management-only keys are flattened too (used by reset + the startup seeder)
    ifUnset("OPERATOR_CSV_PARSER_MAX_COLUMNS")(
      defaults.get("csv_parser_max_columns") shouldBe Some("512")
    )
    // the invite-only switch, seeded from the variable the user system has always read
    ifUnset("USER_SYS_INVITE_ONLY")(defaults.get("invite_only") shouldBe Some("true"))
    // every value is rendered as a String
    defaults.values.foreach(_ shouldBe a[String])
  }

  it should "keep management-only keys out of the public gui/dataset/model whitelist" in {
    // csv_parser_max_columns is seeded and resettable (present in allDefaults)
    // but lives under `operator`, so it must never reach the anonymous
    // /config/settings/public payload.
    DefaultsConfig.allDefaults.keySet should contain("csv_parser_max_columns")
    DefaultsConfig.keysUnderSections(
      Set("gui", "dataset", "model")
    ) should not contain "csv_parser_max_columns"
  }

  it should "seed the About page as an empty, management-only row" in {
    // "" means "no admin page", so config-service serves the default page that ships with the
    // release. The page is read through /config/pages/about, not the anonymous settings payload.
    DefaultsConfig.allDefaults.get("about_page") shouldBe Some("")
    DefaultsConfig.keysUnderSections(Set("gui", "dataset", "model")) should not contain "about_page"
  }

  "DefaultsConfig.keysUnderSections" should "collect the short keys of the requested sections only" in {
    val guiKeys = DefaultsConfig.keysUnderSections(Set("gui"))
    guiKeys should contain allOf ("logo", "mini_logo", "favicon", "hub_enabled")
    // keys from other sections are excluded
    guiKeys should not contain "dataset_single_file_upload_max_size_mib"
    guiKeys should not contain "always-reset-configurations-to-default-values"

    val datasetKeys = DefaultsConfig.keysUnderSections(Set("dataset"))
    datasetKeys should contain("dataset_single_file_upload_max_size_mib")
    datasetKeys should not contain "logo"

    // `model` is a sibling section, not a sub-section of `dataset`: disjoint sets
    // are what let a model carry a different ceiling.
    val modelKeys = DefaultsConfig.keysUnderSections(Set("model"))
    modelKeys should contain("model_single_file_upload_max_size_mib")
    modelKeys should not contain "dataset_single_file_upload_max_size_mib"
    datasetKeys should not contain "model_single_file_upload_max_size_mib"
  }

  it should "union multiple sections and be empty for an unknown section" in {
    val union = DefaultsConfig.keysUnderSections(Set("gui", "dataset", "model"))
    union should contain allOf ("logo", "dataset_single_file_upload_max_size_mib", "model_single_file_upload_max_size_mib")
    // every returned key exists in allDefaults under the same short name
    union.subsetOf(DefaultsConfig.allDefaults.keySet) shouldBe true

    DefaultsConfig.keysUnderSections(Set("no-such-section")) shouldBe empty
    DefaultsConfig.keysUnderSections(Set.empty) shouldBe empty
  }
}
