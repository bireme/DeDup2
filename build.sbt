name := "DeDup2"

version := "1.15.4"

scalaVersion := "3.10.1"

val luceneVersion = "10.6.1"
val commonsCVSVersion = "1.14.1"
val playJsonVersion = "3.1.0-M10"
val mysqlConnectorJVersion = "26.10.0"
val mongoVersion = "5.17.0"
val munitVersion = "1.3.6"
val oxVersion = "1.1.3"
val jettyVersion = "12.1.16"

libraryDependencies ++= Seq(
  "org.apache.lucene" % "lucene-analysis-common" % luceneVersion,
  "org.apache.lucene" % "lucene-core" % luceneVersion,
  "org.apache.lucene" % "lucene-queryparser" % luceneVersion,
  "org.apache.lucene" % "lucene-backward-codecs" % luceneVersion,
  "org.apache.commons" % "commons-csv" % commonsCVSVersion,
  "org.playframework" %% "play-json" % playJsonVersion,
  "com.mysql" % "mysql-connector-j" % mysqlConnectorJVersion,
  "org.mongodb" % "mongodb-driver-sync" % mongoVersion,
  "com.softwaremill.ox" %% "core" % oxVersion,
  "org.eclipse.jetty.ee11" % "jetty-ee11-servlet" % jettyVersion,
  "org.scalameta" %% "munit" % munitVersion % Test
)

/*assembly / assemblyMergeStrategy := {
  case "module-info.class" => MergeStrategy.first //MergeStrategy.discard
  case x =>
    val oldStrategy = (assembly / assemblyMergeStrategy).value
    oldStrategy(x)
}*/

assembly / assemblyMergeStrategy := {
  // ServiceLoader registrations (Lucene codecs and analyzers, Jetty, MongoDB...)
  // must be merged, not discarded, or the jar cannot open any Lucene index.
  case PathList("META-INF", "services", _*) => MergeStrategy.filterDistinctLines
  case PathList("META-INF", _*)             => MergeStrategy.discard
  case _                                    => MergeStrategy.first
}

scalacOptions ++= Seq("-unchecked", "-deprecation", "-feature", "-Wunused:all")

// Scalafix: SemanticDB is required by the RemoveUnused and OrganizeImports rules
semanticdbEnabled := true
