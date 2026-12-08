package controllers.auth

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString
import org.specs2.mutable.Specification
import play.api.libs.streams.Accumulator
import play.api.mvc._
import play.api.mvc.Results.Ok
import play.api.test.FakeRequest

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

  def run(action: EssentialAction): Try[Result] =
    Try(Await.result(action(FakeRequest("POST", "/tx/insert")).run(Source.single(ByteString("{}"))), 5.seconds))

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
  }
}
