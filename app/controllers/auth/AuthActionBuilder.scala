package controllers.auth

import org.apache.pekko.stream.scaladsl.Sink
import play.api.libs.streams.Accumulator
import play.api.mvc._

import scala.concurrent.{ ExecutionContext, Future }

abstract class AuthActionBuilder(val requiredRights: Rights)(implicit val executionContext: ExecutionContext)
  extends ActionBuilder[AuthRequestWithRights, AnyContent] {

  /**
   * Checks that the caller has `requiredRights`; a failed Future refuses the request, and the
   * application's error handler turns the exception into the response.
   *
   * It gets only the request header, because it runs before the body parser: a parser may have
   * side effects (TxController's insert and upsert write the features to the database while
   * they parse), so a refused request must never reach it.
   */
  def authorize(request: RequestHeader): Future[Unit]

  override protected def composeParser[A](bodyParser: BodyParser[A]): BodyParser[A] =
    BodyParser(s"authorized($bodyParser)") { request =>
      val authorizedSink = authorize(request).map(_ => bodyParser(request).toSink)
      Accumulator(Sink.futureSink(authorizedSink).mapMaterializedValue(_.flatten))
    }

  // Every action of this builder parses its body through composeParser, so the request is authorized by now.
  override def invokeBlock[A](request: Request[A], block: AuthRequestWithRights[A] => Future[Result]): Future[Result] =
    block(new AuthRequestWithRights[A](request) {
      override def rights: Rights = requiredRights
    })
}
