import * as mtel from "@monotelemetry/node";

mtel.init({ source: { service: "comments" } });

function publish(mentions: number, error?: Error) {
  if (error) {
    mtel.event("comment.failed", { error } satisfies mtel.EventBody);
    return;
  }
  mtel.event("comment.posted", { characters: 128, mentions });
}

mtel.scope({ user_id: "U7", post_id: "P42", comment_id: "C9" }).run(() => publish(2));
await mtel.shutdown();
