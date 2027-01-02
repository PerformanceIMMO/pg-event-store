import sbt.*

object Libraries {
  val zio_version = "2.1.28"
  val doobie_version = "1.0.0-RC14"

  val zio = Seq(
    "dev.zio" %% "zio" % zio_version,
    "dev.zio" %% "zio-streams" % zio_version
  )

  val `zio-test`: Seq[ModuleID] = Seq(
    "dev.zio" %% "zio-test" % zio_version,
    "dev.zio" %% "zio-test-magnolia" % zio_version,
    "dev.zio" %% "zio-test-sbt" % zio_version
  )

  val `zio-json-libs` = Seq(
    "dev.zio" %% "zio-json" % "1.2.0"
  )

  val doobie = Seq(
    "dev.zio" %% "zio-interop-cats" % "23.1.0.15",
    "org.typelevel" %% "doobie-core" % doobie_version,
    "org.typelevel" %% "doobie-postgres" % doobie_version,
    "org.typelevel" %% "doobie-hikari" % doobie_version
  )

  val logback = Seq(
    "ch.qos.logback" % "logback-classic" % "1.6.9"
  )

  val `play-json-libs` = Seq(
    "com.typesafe.play" %% "play-json" % "2.10.8",
    "org.julienrf" %% "play-json-derived-codecs" % "7.0.0"
  )

  val `postgres-test-container` = Seq(
    "com.dimafeng" %% "testcontainers-scala-postgresql" % "0.44.1"
  )

  implicit class TestOps(libs: Seq[ModuleID]) {
    def asTest: Seq[ModuleID] = libs.map(_ % Test)
  }
}
