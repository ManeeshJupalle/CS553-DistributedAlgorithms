ThisBuild / scalaVersion := "3.3.4"
ThisBuild / version      := "0.1.0"
ThisBuild / organization := "edu.uic.cs553"

// Akka 2.8.5 is published for Scala 2.13; cross-build shim lets Scala 3 consume it.
val akkaVersion = "2.8.5"

lazy val commonSettings = Seq(
  scalacOptions ++= Seq(
    "-encoding", "UTF-8",
    "-deprecation",
    "-feature",
    "-unchecked"
  ),
  libraryDependencies ++= Seq(
    // Akka Classic (cross-compiled from 2.13 for Scala 3)
    ("com.typesafe.akka" %% "akka-actor"   % akkaVersion).cross(CrossVersion.for3Use2_13),
    ("com.typesafe.akka" %% "akka-testkit" % akkaVersion % Test).cross(CrossVersion.for3Use2_13),
    // Logging
    ("com.typesafe.akka" %% "akka-slf4j" % akkaVersion).cross(CrossVersion.for3Use2_13),
    "ch.qos.logback" % "logback-classic" % "1.4.11",
    // Configuration
    "com.typesafe" % "config" % "1.4.3",
    // Testing
    "org.scalatest" %% "scalatest" % "3.2.17" % Test
  )
)

// ── sim-core: graph model, edge labels, node PDFs, serialization, config ──
lazy val simCore = project.in(file("sim-core"))
  .settings(commonSettings)
  .settings(
    name := "sim-core",
    libraryDependencies ++= Seq(
      // JSON serialization — upickle has native Scala 3 support
      "com.lihaoyi" %% "upickle" % "3.1.3"
    )
  )

// ── sim-algorithms: algorithm trait + Echo-Extinction + Peterson-Kearns ──
lazy val simAlgorithms = project.in(file("sim-algorithms"))
  .dependsOn(simCore)
  .settings(commonSettings)
  .settings(name := "sim-algorithms")

// ── sim-runtime-akka: Akka Classic actor runtime, metrics, simulation driver ──
lazy val simRuntime = project.in(file("sim-runtime-akka"))
  .dependsOn(simCore, simAlgorithms)
  .settings(commonSettings)
  .settings(
    name := "sim-runtime-akka",
    libraryDependencies ++= Seq(
      // Dropwizard Metrics as Cinnamon fallback (see project/plugins.sbt)
      "io.dropwizard.metrics" % "metrics-core" % "4.2.22"
    )
  )
  // Cinnamon plugin would be enabled here if the commercial repo were available:
  //   .enablePlugins(Cinnamon)
  //   .settings(
  //     run / cinnamon  := true,
  //     test / cinnamon := true,
  //     cinnamonLogLevel := "INFO",
  //     libraryDependencies ++= Seq(
  //       Cinnamon.library.cinnamonAkka,
  //       Cinnamon.library.cinnamonCHMetrics,
  //       Cinnamon.library.cinnamonJvmMetricsProducer
  //     )
  //   )

// ── sim-cli: command-line entry point ──
lazy val simCli = project.in(file("sim-cli"))
  .dependsOn(simRuntime)
  .settings(commonSettings)
  .settings(name := "sim-cli")

// ── root aggregate ──
lazy val root = project.in(file("."))
  .aggregate(simCore, simAlgorithms, simRuntime, simCli)
  .settings(
    name := "CS553-DistributedSim",
    // Root project should not publish or compile sources itself
    Compile / publishArtifact := false
  )
