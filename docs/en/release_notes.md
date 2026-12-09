# Release Notes<a name="ZH-CN_TOPIC_0000002549054105"></a>

<!-- md-trans-meta sourceCommit=5026f58a00bad13ca98c61abcbe55e9934715eb7 translatedAt=2026-09-15T08:19:44.303Z pushedAt=2026-09-15T09:54:24.783Z -->

## Version Requirements<a name="ZH-CN_TOPIC_0000002517493640"></a>

### Product Version<a name="ZH-CN_TOPIC_0000002517333734"></a>

| Item          | Content          |
|-------------|------------------|
| Product Name        | Kunpeng BoostKit |
| Product Version      | 26.3.0           |
| Software Name        | OmniStream       |
| Software Version     | 1.5.0            |

### Software Versions<a name="ZH-CN_TOPIC_0000002517493642"></a>

|Item| Version                                            |
|--|----------------------------------------------------|
|OS| openEuler 22.03 LTS SP4                            |
|JDK| BiSheng JDK 17 (BiSheng JDK 17.0.18-b13 recommended) |
|Flink| 1.16.3                                             |
|Docker| 19.03.15                                           |
|Nexmark| v0.3.0                                             |

### Hardware Version<a name="ZH-CN_TOPIC_0000002517493676"></a>

<a name="table305mcpsimp"></a>
<table><tbody><tr id="row315mcpsimp"><th class="firstcol" valign="top" width="30%" id="mcps1.1.3.1.1"><p id="p317mcpsimp"><a name="p317mcpsimp"></a><a name="p317mcpsimp"></a>Processor</p>
</th>
<td class="cellrowborder" valign="top" width="70%" headers="mcps1.1.3.1.1 "><p id="p319mcpsimp"><a name="p319mcpsimp"></a><a name="p319mcpsimp"></a>Kunpeng 920</p>
</td>
</tr>
<tr id="row320mcpsimp"><th class="firstcol" valign="top" width="30%" id="mcps1.1.3.2.1"><p id="p322mcpsimp"><a name="p322mcpsimp"></a><a name="p322mcpsimp"></a>Memory size</p>
</th>
<td class="cellrowborder" valign="top" width="70%" headers="mcps1.1.3.2.1 "><p id="p324mcpsimp"><a name="p324mcpsimp"></a><a name="p324mcpsimp"></a>32 GB or greater</p>
</td>
</tr>
</tbody>
</table>

### Virus Scan Result<a name="ZH-CN_TOPIC_0000002549053513"></a>

The software package, release documents, and product documents have been scanned by antivirus software, and no viruses were found.  

| 项目             | 内容                  |
|----------------|---------------------|
| Engine Name    | clamav              |
| Engine Version | 1.0.9               |
| Known Viruses  | 3628221             |
| Scan Time      | 2026-12-07 15:48:21 |
| Scan Result    | OK                  |

## V1.5.0

OmniStream 1.5.0 adds SQL Correlate, operator-level metrics for Calc and Correlate, CSV support in the filesystem connector, task-level fallback for unsupported sources and sinks, additional Boolean and NULL predicates, and configurable source idle timeout. It also expands Flink-compatible savepoint job switching to WindowJoin, WindowAggregate, GroupWindowAggregate, and GroupAggregate.

See the [Chinese release notes](../zh/release_notes.md#v150) for the complete V1.5.0 feature list.

## V1.3.0<a name="ZH-CN_TOPIC_0000002518563132"></a>

### Change Description<a name="ZH-CN_TOPIC_0000002550202869"></a>

The OmniStream feature of Kunpeng BoostKit for Big Data uses native code (C/C++) to implement open-source operators, accelerating the Flink engine execution and improving query performance.

**New Features<a name="section9559165534817"></a>**

- Added support for UDF function registration in the Calc operator. The Calc operator supports the `JSON_VALUE`, `JSON_QUERY`, `COALESCE`, `PROCTIME_MATERIALIZE`, `CHAR_LENGTH`, and `TO_TIMESTAMP_LTZ` built-in functions.
- Added support for the `INTEGER` and `TIMESTAMP_WITH_LOCAL_TIMEZONE(3)` data types in the Calc operator.
- Added support for the WindowAgg and WindowJoin operators in SQL scenarios.

**Modified Features<a name="section299616132492"></a>**

None

**Removed Features<a name="section6480241161013"></a>**

None

### Resolved Issues<a name="ZH-CN_TOPIC_0000002518723034"></a>

None

### Known Issues<a name="ZH-CN_TOPIC_0000002550162875"></a>

None

## V1.2.0<a name="ZH-CN_TOPIC_0000002518563132"></a>

### Change Description<a name="ZH-CN_TOPIC_0000002550202869"></a>

The OmniStream feature of Kunpeng BoostKit for Big Data uses native code (C/C++) to implement open-source operators, accelerating the Flink engine execution and improving query performance.

**New Features<a name="section9559165534817"></a>**

- Added installation content for the header files of dependencies used by the UDF Translator.
- Introduced the OmniStateStore feature for stateful scenarios, improving application performance by reducing RocksDB access frequency.

**Modified Features<a name="section299616132492"></a>**

None

**Removed Features<a name="section6480241161013"></a>**

None

### Resolved Issues<a name="ZH-CN_TOPIC_0000002518723034"></a>

None

### Known Issues<a name="ZH-CN_TOPIC_0000002550162875"></a>

None

## V1.1.0<a name="ZH-CN_TOPIC_0000002517493646"></a>

### Change Description<a name="ZH-CN_TOPIC_0000002548933521"></a>

The OmniStream feature of Kunpeng BoostKit for Big Data uses native code (C/C++) to implement open-source operators, accelerating the Flink engine execution and improving query performance.

**New Features<a name="section9559165534817"></a>**

- SQL: task-level operator rollback mechanism
- DataStream: checkpoint and restore mechanisms for the KeyedCoProcess operator

**Modified Features<a name="section299616132492"></a>**

None

**Removed Features<a name="section6480241161013"></a>**

None

### Resolved Issues<a name="ZH-CN_TOPIC_0000002548933533"></a>

None

### Known Issues<a name="ZH-CN_TOPIC_0000002517493614"></a>

None

## V1.0.0<a name="ZH-CN_TOPIC_0000002549053495"></a>

### Change Description<a name="ZH-CN_TOPIC_0000002548933491"></a>

The OmniStream feature of Kunpeng BoostKit for Big Data uses native code (C/C++) to implement open-source operators, accelerating the Flink engine execution and improving query performance.

**New Features<a name="section9559165534817"></a>**

SQL

- Implemented acceleration for the Calc, GroupAgg, Join, Deduplicate, Rank, Window, and Kafka Source/Sink operators.
- Provided an efficient data organization mode, OmniVec.
- Added support for in-memory and RocksDB state backends.

DataStream

- Implemented acceleration for the Kafka Source, Kafka Sink, Map, FlatMap, Reduce, and Filter Operators.
- Implemented the basic UDF framework and basic translation library, with support for the UDF automatic native framework, and successfully passed both stateful and stateless cases such as DataStream Wordcount.
- Added support for the in-memory state backend.

**Modified Features<a name="section299616132492"></a>**

None

**Removed Features<a name="section6480241161013"></a>**

None

### Resolved Issues<a name="ZH-CN_TOPIC_0000002549053493"></a>

None

### Known Issues<a name="ZH-CN_TOPIC_0000002517333744"></a>

None

## Related Documentation<a name="ZH-CN_TOPIC_0000002548933523"></a>

### Related Documentation<a name="ZH-CN_TOPIC_0000002517333760"></a>

## V1.3 Documentation

### Related Documentation

<table>
  <thead>
    <tr>
      <th style="text-align: left;">Document</th>
      <th style="text-align: left;">Description</th>
      <th style="text-align: left;">Delivery Method</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td style="text-align: left;">OmniStream Release Notes</td>
      <td style="text-align: left;">Provides OmniStream version update and release information.</td>
      <td style="text-align: left;">Open-source repository</td>
    </tr>
    <tr>
      <td style="text-align: left;">OmniStream Quick Start</td>
      <td style="text-align: left;">Provides quick start tutorials to help users quickly understand and use OmniStream.</td>
      <td style="text-align: left;">Open-source repository</td>
    </tr>
    <tr>
      <td style="text-align: left;">OmniStream Installation Guide</td>
      <td style="text-align: left;">Provides guidance on how to install and deploy OmniStream.</td>
      <td style="text-align: left;">Open-source repository</td>
    </tr>
    <tr>
      <td style="text-align: left;">OmniStream User Guide</td>
      <td style="text-align: left;">Provides guidance on how to use OmniStream.</td>
      <td style="text-align: left;">Open-source repository</td>
    </tr>
    <tr>
      <td style="text-align: left;">OmniStream FAQs</td>
      <td style="text-align: left;">Records the issues that may occur during the installation, deployment, and use and their solutions.</td>
      <td style="text-align: left;">Open-source repository</td>
    </tr>
  </tbody>
</table>

### Obtaining Documentation<a name="ZH-CN_TOPIC_0000002517493604"></a>

Visit the [open-source repository](https://gitcode.com/openeuler/OmniStream/blob/master/README_en.md) to view or download related documents.

| Release | Date | Description |
| --- | --- | --- |
| 01 | 2026-09-30 | This is the first official release. |
