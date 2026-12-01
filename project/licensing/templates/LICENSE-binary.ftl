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
  LICENSE of a binary distribution (a dist zip or a Docker image), generated
  from the components it bundles. Properties: `distribution` names what is
  distributed (default "this service"); `npmLocation` where its npm packages
  are (default: compiled into the bundled JavaScript).
-->
${apacheLicense}
================================================================================
THIRD-PARTY COMPONENTS
================================================================================

Apache Texera's binary distribution of ${distribution!"this service"} includes the following third-party components, grouped by license. Each section names the file under licenses/ that holds the full text of its license. Components under the Apache License, Version 2.0 are governed by the same license terms as Apache Texera itself and are listed for completeness.

Locations within the distribution:
<#if ecosystems?seq_contains("maven")>

  - Scala/Java jars ship under the lib/ directory of the Java
    distribution.
</#if>
<#if ecosystems?seq_contains("pypi")>

  - Python packages are installed in the Python environment that
    runs Python workers.
</#if>
<#if ecosystems?seq_contains("npm")>

  - ${npmLocation!"npm packages are compiled into the bundled JavaScript."}
</#if>
<#if hasSources>

  - Source files derived from third-party projects are compiled or
    copied into the distribution and live at the listed paths in the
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
    <#if part.file??>
Full license text: licenses/${part.file}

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
    <#if part.assets?has_content>
Third-party assets:
      <#list part.assets as asset>
  - ${asset.name}
        <#list asset.paths as path>
    ${path}
        </#list>
    ${asset.url}
      </#list>

    </#if>
    <#list part.lists as list>
${list.heading}
      <#list list.entries as entry>
  - ${entry}
      </#list>

    </#list>
  </#list>
</#list>
Individual components may contain their own LICENSE and NOTICE files that
apply to their specific contents; those files continue to govern the use of
those components.
