"""Create local demo secrets once, without echoing or replacing existing ones."""

from pathlib import Path
from secrets import token_hex


def setup():
    template = Path(".env.example").read_text(encoding="utf8")
    try:
        with Path(".env").open("x", encoding="utf8") as out:
            out.write(
                template.replace("JWT_SECRET=replace-me", "JWT_SECRET=" + token_hex(32)).replace(
                    "WEBHOOK_SECRET=replace-me", "WEBHOOK_SECRET=" + token_hex(32)
                )
            )
    except FileExistsError:
        print("Existing .env left unchanged.")
    else:
        print("Created local demo .env. Keep it out of Git.")


if __name__ == "__main__":
    setup()
