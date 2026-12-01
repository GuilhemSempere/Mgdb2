# Embedded Maven repository

This folder is a file-based Maven repository declared in `pom.xml` as `mgdb2-embedded`
(`file://${project.basedir}/repo`). It holds artifacts that are not published to any public repository.

Currently it contains a single artifact: **`org.snpeff:SnpEff:5.2c-slim`**, used by
`fr.cirad.mgdb.annotation.SnpEffAnnotationService` (and, through Mgdb2, by Gigwa2's
`SnpEffAnnotationController`).

Nothing else needs configuring: Maven resolves the jar from here when building Mgdb2 and caches it in
`~/.m2`, from where Gigwa2 picks it up as a transitive dependency of Mgdb2.

> **Generating this jar is a manual procedure.** No build step, CI job or Docker step regenerates or
> checks it. Follow the steps below whenever SnpEff is upgraded, or when Gigwa2's dependencies change
> significantly.

---

## Why a "slim" SnpEff jar?

SnpEff is not available on Maven Central, and its distribution jar (`snpEff.jar`) is an **uber-jar**: it
bundles its own copies of many third-party libraries. Inside the Gigwa2 webapp these would coexist with
the versions Gigwa2 depends on, and Tomcat loads `WEB-INF/lib` jars in an unspecified order, so either
copy might be used at runtime. For SnpEff 5.2c the overlaps were:

| Bundled in SnpEff 5.2c            | Used by Gigwa2 / Mgdb2       |
|-----------------------------------|------------------------------|
| jackson 2.10.5                    | 2.13.4                       |
| commons-io 2.11.0                 | 2.21.0                       |
| commons-codec 1.15                | 1.20.0                       |
| log4j-api 2.17.1 + log4j-core     | log4j-api 2.24.3             |
| log4j-slf4j-impl (SLF4J binding)  | slf4j-reload4j (SLF4J binding) |
| htsjdk (unversioned copy)         | 4.3.0                        |
| gson, jaxb, javax.annotation/activation, commons-math3/jexl/logging, ngs-java | provided too |
| junit, opentest4j, apiguardian    | test-only, useless at runtime |

The two SLF4J bindings alone are enough to break Gigwa2's logging setup.

The slim jar is the official jar **minus** every library Gigwa2 already provides. SnpEff's own code only
uses a small, stable subset of those libraries (a few htsjdk BAM classes, `commons-io`'s
`ReaderInputStream`, `commons-math3`), so it runs fine against Gigwa2's newer versions.

---

## Procedure

Commands below assume they are run from the Mgdb2 project root, with the Gigwa2 project checked out next
to it (`../Gigwa2`) on a branch that depends on Mgdb2's SnpEff integration.

### 1. Get the official SnpEff jar

Take `snpEff.jar` from the SnpEff distribution of the wanted version (e.g. the `snpEff_v5_2c_core.zip`
release), and check its version:

```bash
SRC=/path/to/snpEff.jar
VERSION=5.2c                     # SnpEff version of $SRC
unzip -p "$SRC" META-INF/MANIFEST.MF          # Main-Class must be org.snpeff.SnpEff
```

### 2. Strip the libraries Gigwa2 already provides

```bash
SLIM=/tmp/SnpEff-$VERSION-slim.jar
cp "$SRC" "$SLIM"
zip -q -d "$SLIM" \
  'htsjdk/*' 'com/fasterxml/*' 'com/google/gson/*' 'com/sun/*' \
  'javax/xml/*' 'javax/activation/*' 'javax/annotation/*' \
  'org/apache/commons/codec/*' 'org/apache/commons/io/*' 'org/apache/commons/math3/*' \
  'org/apache/commons/jexl2/*' 'org/apache/commons/logging/*' \
  'org/apache/logging/*' 'org/slf4j/*' 'org/junit/*' 'org/opentest4j/*' 'org/apiguardian/*' \
  'ngs/*' 'gov/nih/*' 'module-info.class' \
  'META-INF/versions/9/module-info.class' 'META-INF/versions/9/org/junit/*' \
  'META-INF/versions/9/org/apache/logging/*' 'META-INF/versions/9/com/sun/*' 'META-INF/versions/9/javax/*' \
  'META-INF/org/apache/logging/*' 'META-INF/services/org.junit*' 'META-INF/services/org.apache.logging*' \
  'META-INF/services/javax.annotation.processing.Processor' 'META-INF/services/javax.xml.bind.JAXBContext' \
  'META-INF/services/com.fasterxml*' 'META-INF/maven/com.fasterxml*' 'META-INF/maven/com.google.code.gson/*' \
  'META-INF/maven/commons-io/*' 'META-INF/maven/commons-codec/*' 'META-INF/maven/org.apache.commons/commons-math3/*' \
  'META-INF/maven/org.apache.commons/commons-jexl/*' 'META-INF/maven/commons-logging/*' \
  'META-INF/maven/org.apache.logging*' 'META-INF/maven/org.slf4j/*' 'META-INF/maven/org.glassfish*' \
  'META-INF/maven/jakarta*' 'META-INF/maven/com.sun*' 'META-INF/maven/javax*' \
  'log4j*' 'Log4j-*' 'META-INF/*.SF' 'META-INF/*.RSA' 'META-INF/*.DSA'
```

`zip` may warn about patterns matching nothing; that is harmless.
Everything else is kept: `org/snpeff` itself and the libraries Gigwa2 does not provide (trove, biojava,
rcsb, freemarker, jgrapht, jheaps, apfloat, forester, charts4j, msgpack, mjson, vecmath, DistLib,
commons-cli/compress/lang, xz, snappy).

**For a new SnpEff version, do not reuse this list blindly**: list what the new jar bundles and compare
it with Gigwa2's dependencies (step 3 does exactly that).

```bash
# libraries bundled in the jar, with versions when available
for p in $(unzip -Z1 "$SRC" | grep 'pom.properties$'); do
  unzip -p "$SRC" "$p" | awk -F= '/^groupId/{g=$2}/^artifactId/{a=$2}/^version/{v=$2}END{print g":"a" "v}'
done | sort
# top-level packages bundled in the jar
unzip -Z1 "$SRC" | grep '\.class$' | cut -d/ -f1-3 | sort | uniq -c | sort -rn | head -50
```

### 3. Verify the slim jar against Gigwa2's runtime classpath

```bash
(cd ../Gigwa2 && mvn -q dependency:build-classpath -Dmdep.outputFile=/tmp/gigwa.cp)

# index of every class available on Gigwa2's classpath
for j in $(tr ':' '\n' < /tmp/gigwa.cp); do [ -f "$j" ] && unzip -Z1 "$j" 2>/dev/null | grep '\.class$'; done \
  | sed -E 's#^META-INF/versions/[0-9]+/##; s#\.class$##; s#/#.#g' | sort -u > /tmp/cp_classes.txt

# index of the slim jar's classes
unzip -Z1 "$SLIM" | grep '\.class$' \
  | sed -E 's#^META-INF/versions/[0-9]+/##; s#\.class$##; s#/#.#g' | sort -u > /tmp/slim_classes.txt
```

**a. No duplicates.** This must print nothing (otherwise, strip the reported packages too):

```bash
comm -12 /tmp/slim_classes.txt /tmp/cp_classes.txt | sed -E 's/\.[A-Z][^.]*$//' | sort | uniq -c
```

**b. No missing classes.** Classes referenced by the slim jar that are neither in it, nor in Gigwa2's
classpath, nor in the JDK:

```bash
jdeps -verbose:class --multi-release 17 "$SLIM" 2>/dev/null \
  | awk '$2=="->" && /not found/{print $3}' | sort -u | comm -23 - /tmp/cp_classes.txt
```

The only acceptable leftovers are optional integrations that the original jar cannot load either:
`org.jdom*`, `org.python*`, `org.jaxen*`, `org.dom4j*`, `org.apache.tools.ant*`, `org.apache.xpath*`,
`org.apache.xml*`, `org.zeroturnaround*`, `com.itextpdf*`, `org.apache.log.*` (Avalon), `org.osgi*`,
`com.github.luben.zstd*`, `org.brotli*`, `java.util.jar.Pack200*`. Anything else, in particular
anything referenced from `org.snpeff.*`, means a stripped package must be put back.

**c. Identical annotation results.** Annotate a small VCF with an installed genome, once with the slim
jar on Gigwa2's classpath and once with the original jar; outputs must match:

```bash
CFG=/path/to/snpEff.config  DATA=/path/to/snpEff/data  GENOME=Arabidopsis_lyrata
java -Xmx4g -cp "$SLIM:$(cat /tmp/gigwa.cp)" org.snpeff.SnpEff ann -noStats -c $CFG -dataDir $DATA $GENOME test.vcf > out_slim.vcf
java -Xmx4g -cp "$SRC"                         org.snpeff.SnpEff ann -noStats -c $CFG -dataDir $DATA $GENOME test.vcf > out_orig.vcf
diff <(grep -v '^##SnpEff' out_slim.vcf) <(grep -v '^##SnpEff' out_orig.vcf) && echo IDENTICAL
```

Include a few variant types in `test.vcf` (coding, intergenic, multi-allelic).

### 4. Publish it into this repository

```bash
mvn install:install-file -Dfile="$SLIM" -DgroupId=org.snpeff -DartifactId=SnpEff \
    -Dversion=$VERSION-slim -Dpackaging=jar -DgeneratePom=true -DlocalRepositoryPath="$PWD/repo"
cd repo/org/snpeff/SnpEff
rm -f maven-metadata-local.xml $VERSION-slim/_remote.repositories
cd $VERSION-slim && for f in *.jar *.pom; do sha1sum "$f" | cut -d' ' -f1 > "$f.sha1"; done
```

Then, in Mgdb2's `pom.xml`, set the `org.snpeff:SnpEff` dependency version to `$VERSION-slim`, and
`git rm` the previous version's folder from `repo/`.

### 5. Rebuild and test

1. `mvn install` Mgdb2, then build Gigwa2 (in Eclipse: Maven > Update Project on both).
2. Check that `WEB-INF/lib` of the deployed webapp contains `SnpEff-$VERSION-slim.jar` and no other
   SnpEff jar.
3. In Gigwa2, install a genome, annotate a run, and export the annotated data.

---

## Runtime configuration (Gigwa2 `config.properties`)

These are independent of the jar but required for annotation to work:

- `snpEffConfigFile`: path to a **complete** SnpEff config file, i.e. one that defines
  `database.repository` (needed to download genome databases) and the genomes to offer.
  Partial files such as `snpEff.ENSEMBL_105.config` only contain genome entries; using one directly
  fails with *"Cannot find database repository. Missing 'database.repository' property in config file?"*.
  To offer extra genomes, append their entries to a copy of the main `snpEff.config`.
- `snpEffDataRepository`: directory holding the installed genome databases (one sub-folder per genome).

Online annotation is only available when both are defined.

---

## Known issues when running SnpEff in a multi-user webapp

SnpEff is designed as a command-line tool (one run per JVM). Embedded in Gigwa, several users (or several
requests of the same user) may use it concurrently, which exposes JVM-wide state. Findings below were made
on the SnpEff 5.2 sources (`org/snpeff/...`) and on Mgdb2's `SnpEffAnnotationService`; line numbers may
drift with future versions.

### In SnpEff

1. **`Config` is a global singleton (main issue).**
   `snpEffect/Config.java:54` declares `private static Config configInstance`; both constructors do
   `configInstance = this` (lines 94 and 596) and `Config.get()` returns it. About 20 classes read
   `Config.get()` *while annotating* (`Transcript`, `Variant`, `VariantEffect`, `SnpEffectPredictor`,
   `HgvsDna`/`HgvsProtein`, `GenomicSequences`, `MarkerSerializer`, `Log`...).
   Gigwa creates a `Config` in `annotateRun`, `getDownloadableGenomes`, both `downloadGenome` methods and
   (via `new SnpEff(...)`) in `importGenome`, so merely opening the annotation page (which lists
   downloadable genomes) replaces the global instance.
   *Concrete consequence:* `binseq/GenomicSequences.java:238` and `:276` locate sequence files through
   `Config.get().getFileNameSequence(chr)`, lazily loaded during annotation by `HgvsDna.java:146`
   (HGVS notation of indels). If another `Config` was created meanwhile, a running annotation looks for
   another genome's sequence file (or a non-existent `<data>//sequence.<chr>.bin`), silently producing
   wrong or degraded HGVS annotations.
   The boolean options read via `Config.get()` (`isTreatAllAsProteinCoding`, `isHgvs`,
   `isErrorOnMissingChromo`...) currently have the same defaults in every `Config` Gigwa creates, so
   swapping the instance only matters for sequence loading at the moment.

2. **`CodonTables` is a non-thread-safe global.**
   `codons/CodonTables.java:24` is a singleton holding plain `HashMap`s, rewritten by every `Config`
   constructor (`Config.java:194` / `198`) while annotation threads read them. Keys are genome names so the
   content stays the same; the risk is `HashMap` corruption under concurrent writes.

3. **`Log` has global, unsynchronized state.**
   `util/Log.java:21` `warnCount` is a plain `HashMap` updated by warnings, including from the annotation
   thread pool of a single job. `Log.java:23` `fatalErrorBehabiour` is JVM-wide; Gigwa sets it to
   `EXCEPTION` in a static block (`SnpEffAnnotationService`), which must never be reset or SnpEff fatal
   errors would call `System.exit`.

4. **`System.exit` calls can stop Tomcat.**
   `SnpEffCmdBuild.java:484` (`usage()`), `SnpEff.java:1303` (`usage()`) and `SnpEff.java:1121`
   (`-version`) call `System.exit`. `importGenome` runs `new SnpEff(args).run()` inside the webapp JVM:
   reference formats are validated beforehand, but any wrong argument would kill the server.

Harmless: `Genome.genomeIdCounter` (non-atomic but only used for ids), the many `debug`/`verbose` flags and
static constants.

### In Gigwa's `SnpEffAnnotationService` (Mgdb2)

| Location | Issue |
|---|---|
| `projectEffects` (filled in `annotateVariant`) | `TreeSet` filled concurrently by the annotation thread pool: not thread-safe, may be corrupted or throw `ConcurrentModificationException`, **even with a single user**. |
| `unplacedVariants` in `annotateRun` | Plain `HashMap` written from several threads. Same issue. |
| `importGenome`: `System.setOut` / `System.setErr` | Redirects the whole JVM's output during a build (capturing other threads' output); restoring to `FileDescriptor.out/err` bypasses Tomcat's console capture; two concurrent builds mix their output. |
| `downloadGenome`: temp file | `java.io.tmpdir/<zip name>`: two users installing the same genome write to the same file. |
| `importGenome`: config check + append | Not atomic: two imports may race, and `sweepFailedInstall` rewrites the whole file, possibly dropping lines added by another import. |

### Recommended fixes (cheapest first)

1. Make Gigwa's own collections thread-safe: `ConcurrentHashMap.newKeySet()` / `ConcurrentSkipListSet`
   for `projectEffects` (copied back into the project's `TreeSet` before saving), `ConcurrentHashMap` for
   `unplacedVariants`, unique temp files (`Files.createTempFile`) for downloads.
2. Serialize all SnpEff operations JVM-wide (a single lock or a one-thread executor around annotate,
   download and import/build). This neutralizes SnpEff issues 1 to 3; annotation already runs in the
   background, so queueing jobs is cheap.
3. Stop instantiating `Config` just to list genomes: parse the `*.genome :` lines of the config file once
   and cache the result.
4. Run `build` in a separate process (`java -cp SnpEff-<version>-slim.jar org.snpeff.SnpEff build ...`):
   removes both the `System.exit` risk and the `System.setOut/setErr` redirection.
5. Lock the config file during the existence check + append in `importGenome`.

When upgrading SnpEff, re-check for non-final static fields along the code paths Gigwa uses, e.g.:

```bash
grep -rnP '^\s*(public|protected|private)?\s*static\s+(?!final)[\w<>\[\], .?]+\s+\w+\s*(=|;)' --include=*.java src/main/java/org/snpeff
grep -rn 'Config\.get()' --include=*.java src/main/java/org/snpeff | grep -v commandLine
grep -rn 'System\.exit' --include=*.java src/main/java/org/snpeff
```
