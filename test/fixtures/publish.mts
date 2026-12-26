import * as mtel from "@monotelemetry/node";

interface Deployment {
  service: string;
  node?: { id: number; regions: readonly string[] };
}

const source: Deployment = { service: "comments", node: { id: 5, regions: ["east"] } };
mtel.init({ source });
const worker = mtel.createEmitter({ source });
await worker.shutdown();

interface Post {
  characters: number;
  mentions: number;
}

interface Discussion {
  user_id: string;
  post_id: string;
  comment_id: string;
}

function publish(mentions: number, error?: Error) {
  if (error) {
    mtel.event("comment.failed", { error } satisfies mtel.EventBody);
    return;
  }
  const post: Post = { characters: 128, mentions };
  mtel.event("comment.posted", post);
}

const ids: Discussion = { user_id: "U7", post_id: "P42", comment_id: "C9" };
mtel.scope(ids).run(() => publish(2));
await mtel.shutdown();
