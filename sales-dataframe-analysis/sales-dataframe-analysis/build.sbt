// ---------------------------------------------------------------------------
// Big Data Analytics (23AID302) - Assignment 2
// Sales Data Processing and Business Intelligence Using Spark DataFrames
// ---------------------------------------------------------------------------

ThisBuild / organization := "bda.assignment2"
ThisBuild / version      := "1.0.0"
ThisBuild / scalaVersion := "2.12.18"   // must match the Scala version Spark 3.5.x is built with

val sparkVersion = "3.5.10"

// Spark 3.x on JDK 9+ needs these JVM module options when it is NOT started through
// spark-submit (for example `sbt run` or running from an IDE). This is the exact list that
// Spark's own launcher adds (org.apache.spark.launcher.JavaModuleOptions).
val sparkJvmModuleOptions = Seq(
  "-XX:+IgnoreUnrecognizedVMOptions",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
  "-Djdk.reflect.useDirectMethodHandle=false"
)

val isJava9OrLater = !sys.props("java.specification.version").startsWith("1.")

lazy val root = (project in file("."))
  .settings(
    name := "sales-dataframe-analysis",

    libraryDependencies += "org.apache.spark" %% "spark-sql" % sparkVersion,

    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-encoding", "UTF-8"),

    Compile / run / mainClass := Some("bda.assignment2.SalesAnalysis"),

    // Run Spark in a separate JVM so the module options above can be applied.
    run / fork           := true,
    run / connectInput   := true,                 // lets `--keep-alive` read ENTER from the console
    run / baseDirectory  := baseDirectory.value,  // data/ paths resolve from the project root
    run / outputStrategy := Some(StdoutOutput),
    run / javaOptions   ++= Seq("-Xmx2g") ++ (if (isJava9OrLater) sparkJvmModuleOptions else Nil)
  )
