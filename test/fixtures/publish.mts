import * as mtel from "monotelemetry";

mtel.init({ source: { service: "comments" } });

function publish(mentions: number) {
  mtel.event("comment.posted", { characters: 128, mentions });
}

mtel.scope({ user_id: "U7", post_id: "P42", comment_id: "C9" }).run(() => publish(2));
