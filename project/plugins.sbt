// Cinnamon (Lightbend Telemetry) requires a commercial Lightbend subscription.
// The plugin is commented out because it needs access to the Lightbend commercial
// repository, which requires credentials. A custom Dropwizard Metrics-based
// instrumentation layer is used as the active fallback.
//
// To enable Cinnamon, uncomment the following lines and configure your
// Lightbend credentials in ~/.lightbend/commercial.credentials:
//
// resolvers += "lightbend-commercial" at "https://repo.lightbend.com/commercial-releases"
// addSbtPlugin("com.lightbend.cinnamon" % "sbt-cinnamon" % "2.21.4")
