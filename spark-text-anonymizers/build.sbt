ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version := "1.0.0"

lazy val root = (project in file("."))
  .settings(
    name := "text-anonymizers",
    libraryDependencies += "org.apache.spark" %% "spark-sql" % "3.3.0" % "provided"
  )
