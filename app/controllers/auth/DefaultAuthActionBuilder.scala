package controllers.auth

import play.api.mvc._

import scala.concurrent.{ ExecutionContext, Future }

class DefaultAuthActionBuilder(requiredRights: Rights, parsers: PlayBodyParsers)(implicit ec: ExecutionContext)
  extends AuthActionBuilder(requiredRights) {

  override def parser: BodyParser[AnyContent] = parsers.anyContent

  override def authorize(request: RequestHeader): Future[Unit] = Future.unit
}
