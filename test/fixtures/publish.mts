import * as mtel from "@monotelemetry/node";
import { spanProcessor } from "@monotelemetry/node/opentelemetry";

mtel.init({ source: { service: "comments" } });
const processor = spanProcessor();

function publish(mentions: number) {
  mtel.event("comment.posted", { characters: 128, mentions });
}

mtel.scope({ user_id: "U7", post_id: "P42", comment_id: "C9" }).run(() => publish(2));
await processor.shutdown();
