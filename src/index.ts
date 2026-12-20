import type { Env } from './config';
import { runOnce } from './run';

export default {
	async scheduled(controller, env, ctx) {
		// Ignore the retired trigger while cron changes propagate.
		if (controller.cron === '1-59/2 * * * *') return;
		ctx.waitUntil(
			runOnce(env).catch((e) => {
				console.error(JSON.stringify({ event: 'run_failed', cron: controller.cron, error: String(e).slice(0, 500) }));
			})
		);
	}
} satisfies ExportedHandler<Env>;
