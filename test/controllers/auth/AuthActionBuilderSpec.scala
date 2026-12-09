package controllers.auth

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{ Sink, Source }
import org.apache.pekko.util.ByteString
import org.specs2.mutable.Specification
import play.api.libs.streams.Accumulator
import play.api.mvc._
import play.api.mvc.Results.{ BadRequest, Ok }
import play.api.test.FakeRequest
import play.core.server.{ PekkoHttpServer, ServerConfig }

import java.io.ByteArrayInputStream
import java.net.URI
import java.net.http.HttpRequest.BodyPublishers.{ noBody, ofInputStream, ofString }
import java.net.http.{ HttpClient, HttpRequest, HttpResponse }
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration._
import scala.concurrent.{ Await, ExecutionContext, Future }
import scala.util.Try

/**
 * A body parser may have side effects: TxController's insert and upsert write the features
 * to the database while they parse. So the rights check must come before the body parser,
 * and a refused request must never reach it.
 */
class AuthActionBuilderSpec extends Specification {

  implicit val system: ActorSystem       = ActorSystem("AuthActionBuilderSpec")
  implicit val mat: Materializer         = Materializer.matFromSystem
  implicit val ec: ExecutionContext      = system.dispatcher
  val parsers: PlayBodyParsers           = PlayBodyParsers()

  case class Refused() extends RuntimeException("refused")

  /** A parser that counts how often it reads a body, like TxController's writing parser. */
  class RecordingParser {
    val calls = new AtomicInteger(0)
    val parser: BodyParser[String] = BodyParser("recording") { _ =>
      Accumulator.done(Future.successful(Right { calls.incrementAndGet(); "parsed" }))
    }
  }

  def refusing: AuthActionBuilder = new AuthActionBuilder(Rights.Write) {
    override def parser: BodyParser[AnyContent]                = parsers.anyContent
    override def authorize(request: RequestHeader): Future[Unit] = Future.failed(Refused())
  }

  def allowing: AuthActionBuilder = new DefaultAuthActionBuilder(Rights.Write, parsers)

  /** Allows the request only after a while, like a rights check that asks another service. */
  def allowingLater: AuthActionBuilder = new AuthActionBuilder(Rights.Read) {
    override def parser: BodyParser[AnyContent]                = parsers.anyContent
    override def authorize(request: RequestHeader): Future[Unit] =
      org.apache.pekko.pattern.after(200.millis)(Future.unit)
  }

  def run(action: EssentialAction): Try[Result] =
    Try(Await.result(action(FakeRequest("POST", "/tx/insert")).run(Source.single(ByteString("{}"))), 5.seconds))

  /** A request without a body, as Play's server runs it: the body stream ends without an element. */
  def runWithoutBody(action: EssentialAction): Try[Result] =
    Try(Await.result(action(FakeRequest("GET", "/databases")).run(), 5.seconds))

  /** The status of a real HTTP request: only Play's server decides how a body, or none, reaches the parser. */
  def statusOverHttp(method: String, body: HttpRequest.BodyPublisher)(action: EssentialAction): Int = {
    val server = PekkoHttpServer.fromRouterWithComponents(ServerConfig(port = Some(0)))(_ => { case _ => action })
    try {
      val request = HttpRequest.newBuilder(URI.create(s"http://localhost:${server.httpPort.get}/")).method(method, body).build()
      HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.discarding()).statusCode()
    } finally server.stop()
  }

  "An AuthActionBuilder" should {

    "never run the body parser of a refused request" in {
      val recording = new RecordingParser
      val result    = run(refusing.async(recording.parser)(_ => Future.successful(Ok)))
      result must beFailedTry.withThrowable[Refused]
      recording.calls.get must_=== 0
    }

    "refuse an action that uses the builder's default parser" in {
      val ran    = new AtomicInteger(0)
      val result = run(refusing.async { _ => ran.incrementAndGet(); Future.successful(Ok) })
      result must beFailedTry.withThrowable[Refused]
      ran.get must_=== 0
    }

    "run the body parser and the action of an allowed request" in {
      val recording = new RecordingParser
      val result    = run(allowing.async(recording.parser)(r => Future.successful(Ok(s"${r.body} ${r.rights}"))))
      result.map(_.header.status) must beSuccessfulTry(200)
      recording.calls.get must_=== 1
    }

    "run the action of an allowed request without a body" in {
      val result = runWithoutBody(allowing.async(_ => Future.successful(Ok)))
      result.map(_.header.status) must beSuccessfulTry(200)
    }

    "run the action of a request without a body when the rights check answers after the body ended" in {
      val result = runWithoutBody(allowingLater.async(_ => Future.successful(Ok)))
      result.map(_.header.status) must beSuccessfulTry(200)
    }

    "refuse a request without a body" in {
      val ran    = new AtomicInteger(0)
      val result = runWithoutBody(refusing.async { _ => ran.incrementAndGet(); Future.successful(Ok) })
      result must beFailedTry.withThrowable[Refused]
      ran.get must_=== 0
    }
  }

  "An AuthActionBuilder behind Play's HTTP server" should {

    "answer a GET" in {
      statusOverHttp("GET", noBody)(allowingLater.async(_ => Future.successful(Ok))) must_=== 200
    }

    "answer a DELETE without a body" in {
      statusOverHttp("DELETE", noBody)(allowingLater.async(_ => Future.successful(Ok))) must_=== 200
    }

    "answer a POST with a body" in {
      val action = allowingLater.async(parsers.tolerantText)(r => Future.successful(Ok(r.body)))
      statusOverHttp("POST", ofString("{}"))(action) must_=== 200
    }

    "hand the whole of a streamed body to the parser" in {
      val megabyte = new Array[Byte](1024 * 1024)
      val counting = BodyParser("counting")(_ => Accumulator(Sink.fold[Int, ByteString](0)(_ + _.size)).map(Right(_)))
      val action   = allowingLater.async(counting)(r => Future.successful(if (r.body == megabyte.length) Ok else BadRequest))
      statusOverHttp("POST", ofInputStream(() => new ByteArrayInputStream(megabyte)))(action) must_=== 200
    }
  }
}
