import type { Env } from './config';
import { BACKFILL_AI_CRON, runBackfillAi, runOnce } from './run';

export default {
	async scheduled(controller, env, ctx) {
		const job = controller.cron === BACKFILL_AI_CRON ? runBackfillAi(env) : runOnce(env);
		ctx.waitUntil(
			job.catch((e) => {
				console.error(JSON.stringify({ event: 'run_failed', cron: controller.cron, error: String(e).slice(0, 500) }));
			})
		);
	}
} satisfies ExportedHandler<Env>;
