from __future__ import annotations

import argparse
import json

from .service import Mail


def main() -> None:
    parser = argparse.ArgumentParser(description="Просмотр заданий доставки Mail")
    parser.add_argument(
        "--status",
        choices=["pending", "in_progress", "done", "failed"],
        default="failed",
    )
    args = parser.parse_args()
    mail = Mail()

    for sender_user_id in mail.users:
        try:
            route = mail.router.route(sender_user_id, write=False)
            with mail.router.tx(route, (sender_user_id,), write=False) as cur:
                cur.execute(
                    """SELECT sender_user_id, id, message_id, status, locked_by,
                              lease_until, attempts, last_error
                         FROM delivery_job
                        WHERE sender_user_id=%s AND status=%s
                        ORDER BY id""",
                    (sender_user_id, args.status),
                )
                rows = cur.fetchall()
            for row in rows:
                print(json.dumps(row, ensure_ascii=False, default=str))
        except Exception as exc:
            print(
                json.dumps(
                    {"sender_user_id": sender_user_id, "error": str(exc)},
                    ensure_ascii=False,
                )
            )


if __name__ == "__main__":
    main()
