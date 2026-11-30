<#--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
-->
<#--
  LICENSE of a Scala/Java binary distribution, generated from the jars it bundles.
  Its layout is what bin/licensing/concat_license_binary.py parses to merge it with
  the LICENSE-binary of the Python and npm content of an image, so keep section
  headings in step with those files. Properties: `distribution` names what is
  distributed (default "this service").
-->
${apacheLicense}
================================================================================
THIRD-PARTY COMPONENTS
================================================================================

Apache Texera's binary distribution of ${distribution!"this service"} includes the following third-party components, grouped by license. Each section references licenses/ for the full text of the applicable license. Components under the Apache License, Version 2.0 are governed by the same license terms as Apache Texera itself and are listed for completeness.

Locations within the distribution:

  - Scala/Java jars listed below ship under the lib/ directory of
    the Universal zip.
<#list sections as section>
  <#list section.parts as part>
    <#if part.sources?has_content>
      <#assign hasSources = true>
    </#if>
  </#list>
</#list>
<#if hasSources!false>

  - Source files derived from third-party projects are compiled into
    the bundled jars under lib/ and live at the listed paths in the
    Apache Texera source tree.
</#if>

<#list sections as section>
--------------------------------------------------------------------------------
  <#list section.headingLines as line>
${line}
  </#list>
--------------------------------------------------------------------------------

  <#list section.parts as part>
    <#if part.subHeading??>
${part.subHeading}
${part.subHeadingUnderline}

    </#if>
    <#if part.sources?has_content>
Source files derived from third-party ${part.licenseId}-licensed projects:
      <#list part.sources as source>
  - ${source.name}
        <#list source.paths as path>
    ${path}
        </#list>
    ${source.url}
      </#list>

    </#if>
    <#if part.jars?has_content>
Scala/Java jars:
      <#list part.jars as jar>
  - ${jar}
      </#list>

    </#if>
  </#list>
</#list>
Individual jars may contain their own META-INF/LICENSE and META-INF/NOTICE
files that apply to their specific contents; those files continue to govern
the use of those components.
