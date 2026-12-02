/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.web.resource

import io.dropwizard.auth.Auth
import org.apache.texera.auth.SessionUser
import org.apache.texera.common.config.UserSystemConfig
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.USER
import org.apache.texera.dao.jooq.generated.enums.UserRoleEnum
import org.apache.texera.web.resource.EmailTemplate.userRegistrationNotification
import org.apache.texera.web.resource.GmailResource.{
  adminRegistrationNotification,
  context,
  isValidEmail,
  sendEmail,
  senderGmail
}
import org.slf4j.LoggerFactory

import javax.annotation.security.RolesAllowed
import javax.mail.internet.{InternetAddress, MimeMessage}
import javax.mail.{Message, PasswordAuthentication, Session, Transport}
import javax.ws.rs._
import javax.ws.rs.core.Response
import scala.util.{Failure, Success, Try}

case class EmailMessage(
    receiver: String,
    subject: String,
    content: String,
    affiliation: Option[String] = None,
    reason: Option[String] = None
)

object GmailResource {
  private def context =
    SqlServer
      .getInstance()
      .createDSLContext()

  private[resource] def adminRegistrationNotification(
      adminEmail: String,
      emailMessage: EmailMessage
  ): EmailMessage = {
    val requesterName = Option(
      context
        .select(USER.NAME)
        .from(USER)
        .where(USER.EMAIL.eq(emailMessage.receiver))
        .fetchOne(USER.NAME)
    )
    userRegistrationNotification(
      receiverEmail = adminEmail,
      userEmail = Some(emailMessage.receiver),
      userName = requesterName,
      affiliation = emailMessage.affiliation,
      reason = emailMessage.reason,
      toAdmin = true
    )
  }

  private val EmailPattern = "^[A-Za-z0-9+_.-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$".r

  private lazy val senderGmail: String = UserSystemConfig.gmail
  private val smtpProperties = Map(
    "mail.smtp.host" -> "smtp.gmail.com",
    "mail.smtp.port" -> "465",
    "mail.smtp.auth" -> "true",
    "mail.smtp.socketFactory.port" -> "465",
    "mail.smtp.socketFactory.class" -> "javax.net.ssl.SSLSocketFactory",
    // Without these, a mail server that does not answer is waited for without end.
    "mail.smtp.connectiontimeout" -> "30000",
    "mail.smtp.timeout" -> "30000",
    "mail.smtp.writetimeout" -> "30000"
  )

  private def createSession(): Session = {
    Session.getInstance(
      smtpProperties.foldLeft(new java.util.Properties) {
        case (props, (key, value)) =>
          props.put(key, value)
          props
      },
      new javax.mail.Authenticator() {
        override def getPasswordAuthentication: PasswordAuthentication =
          new PasswordAuthentication(senderGmail, UserSystemConfig.smtpPassword)
      }
    )
  }

  private def createMimeMessage(
      session: Session,
      subject: String,
      content: String,
      recipientEmail: String
  ): MimeMessage = {
    val email = new MimeMessage(session)
    email.setFrom(new InternetAddress(senderGmail))
    email.addRecipient(Message.RecipientType.TO, new InternetAddress(recipientEmail))
    email.setSubject(subject)
    email.setText(content)
    email
  }

  def sendEmail(
      emailMessage: EmailMessage,
      recipientEmail: String
  ): Either[String, Unit] = {
    val logger = LoggerFactory.getLogger(this.getClass)

    if (!isValidEmail(recipientEmail)) {
      logger.warn(s"Attempted to send email to invalid address: $recipientEmail")
      return Left("Invalid email format")
    }

    Try {
      val session = createSession()
      val content = contentWithDomain(emailMessage)
      val email = createMimeMessage(session, emailMessage.subject, content, recipientEmail)
      Transport.send(email)
    } match {
      case Success(_)         => Right(())
      case Failure(exception) => Left(s"Failed to send email: ${exception.getMessage}")
    }
  }

  /**
    * Validates whether a given email address has a basic correct format.
    *
    * This method uses a regular expression to ensure the email:
    * - Has a valid local part containing letters, numbers, '+', '_', '.', or '-'
    * - Contains a single '@' character separating the local part and domain
    * - Has a valid domain containing letters, numbers, '.' or '-'
    * - Ends with a domain suffix (e.g., '.com', '.net') that is at least two letters long
    *
    * @param email the email address to validate
    * @return true if the email matches the expected format, false otherwise
    */
  private def isValidEmail(email: String): Boolean =
    email != null && EmailPattern.matches(email)

  private def contentWithDomain(message: EmailMessage): String =
    UserSystemConfig.appDomain match {
      case Some(domain) =>
        s"""${message.content}
           |
           |—
           |Sent from: $domain
           |""".stripMargin
      case None => message.content
    }
}

@Path("/gmail")
class GmailResource {
  @PUT
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/send")
  def sendEmailRequest(emailMessage: EmailMessage, @Auth user: SessionUser): Unit = {
    val recipientEmail = if (emailMessage.receiver.isEmpty) user.getEmail else emailMessage.receiver
    sendEmail(emailMessage, recipientEmail) match {
      case Right(_) => ()
      case Left("Invalid email format") =>
        throw new BadRequestException("Invalid email format")
      case Left(error) =>
        throw new WebApplicationException(error, Response.Status.BAD_GATEWAY)
    }
  }

  @GET
  @RolesAllowed(Array("ADMIN"))
  @Path("/sender/email")
  def getSenderEmail: String = senderGmail

  @POST
  @Path("/notify-unauthorized")
  def notifyUnauthorizedUser(emailMessage: EmailMessage): Unit = {
    val logger = LoggerFactory.getLogger(this.getClass)

    if (!isValidEmail(emailMessage.receiver)) {
      throw new ForbiddenException("Invalid email address.")
    }

    val adminEmails = context
      .select(USER.EMAIL)
      .from(USER)
      .where(USER.ROLE.eq(UserRoleEnum.ADMIN))
      .fetch(USER.EMAIL)
      .iterator()

    while (adminEmails.hasNext) {
      val adminEmail = adminEmails.next()

      try {
        sendEmail(
          adminRegistrationNotification(adminEmail, emailMessage),
          adminEmail
        )
      } catch {
        case ex: Exception =>
          logger.warn(s"Failed to send email to admin: $adminEmail. Error: ${ex.getMessage}")
      }
    }

    try {
      sendEmail(
        userRegistrationNotification(
          receiverEmail = emailMessage.receiver,
          userEmail = None,
          userName = None,
          affiliation = None,
          reason = None,
          toAdmin = false
        ),
        emailMessage.receiver
      )
    } catch {
      case ex: Exception =>
        logger.warn(
          s"Failed to send notification to user: ${emailMessage.receiver}. Error: ${ex.getMessage}"
        )
    }
  }
}
