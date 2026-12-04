"""Outbound notifications."""


def send_close_email(recipient: str, subject: str) -> None:
    print(f"sending {subject!r} to {recipient}")
