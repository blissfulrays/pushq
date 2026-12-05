<script lang="ts">
	import BookOpenIcon from '@lucide/svelte/icons/book-open';
	import CheckIcon from '@lucide/svelte/icons/check';
	import CopyIcon from '@lucide/svelte/icons/copy';
	import GithubIcon from '@lucide/svelte/icons/github';
	import LifeBuoyIcon from '@lucide/svelte/icons/life-buoy';
	import MailIcon from '@lucide/svelte/icons/mail';
	import { auth } from '$lib/auth.svelte';
	import { cn } from '$lib/utils';
	import RailTip from './RailTip.svelte';

	// Help and support at the foot of the rail: email support (opens the mail
	// app, with a copy button), the docs and GitHub issues.

	const SUPPORT_EMAIL = 'support@pushqueue.dev';
	const ISSUES_URL = 'https://github.com/blissfulrays/pushq/issues';

	let open = $state(false);
	let copied = $state(false);
	let el = $state<HTMLElement | null>(null);

	// Prefill who is asking, so support can find the account without a back-and-forth.
	const mailto = $derived.by(() => {
		const s = auth.session;
		const who = [
			s?.user?.email && `Account: ${s.user.email}`,
			s?.team && `Team: ${s.team.name} (id ${s.team.id})`
		].filter(Boolean);
		const body = `Describe your issue here.\n\n${who.join('\n')}`.trim();
		return `mailto:${SUPPORT_EMAIL}?subject=${encodeURIComponent('pushq support request')}&body=${encodeURIComponent(body)}`;
	});

	function onWindowClick(e: MouseEvent) {
		if (open && el && !el.contains(e.target as Node)) open = false;
	}

	async function copyEmail() {
		try {
			await navigator.clipboard.writeText(SUPPORT_EMAIL);
			copied = true;
			setTimeout(() => (copied = false), 1500);
		} catch {
			/* clipboard blocked: the address is shown in the menu */
		}
	}

	const item = 'flex min-w-0 flex-1 items-center gap-2 rounded-lg px-2.5 py-1.5 text-left text-sm hover:bg-muted';
</script>

<svelte:window onclick={onWindowClick} onkeydown={(e) => e.key === 'Escape' && (open = false)} />

<div class="group/tip relative" bind:this={el}>
	<button
		type="button"
		class={cn(
			'grid size-9 place-items-center rounded-lg transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand',
			open ? 'bg-muted text-foreground' : 'text-muted-foreground hover:bg-muted hover:text-foreground'
		)}
		aria-haspopup="menu"
		aria-expanded={open}
		aria-label="Help and support"
		onclick={() => (open = !open)}
	>
		<LifeBuoyIcon class="size-[18px]" strokeWidth={1.7} />
	</button>
	{#if !open}<RailTip>Help and support</RailTip>{/if}

	{#if open}
		<div
			role="menu"
			class="absolute bottom-0 left-[calc(100%+12px)] z-50 w-64 rounded-xl border bg-popover p-1 text-popover-foreground shadow-2xl"
		>
			<p class="px-2.5 pb-1 pt-1.5 font-mono text-[10px] uppercase tracking-wider text-subtle">Help and support</p>
			<div class="flex items-center gap-1">
				<a role="menuitem" href={mailto} class={item} onclick={() => (open = false)}>
					<MailIcon class="size-3.5 shrink-0 text-muted-foreground" />
					<span class="min-w-0">
						<span class="block">Email support</span>
						<span class="block truncate font-mono text-[11px] text-subtle">{SUPPORT_EMAIL}</span>
					</span>
				</a>
				<button
					type="button"
					class="grid size-8 shrink-0 place-items-center rounded-lg text-muted-foreground hover:bg-muted hover:text-foreground"
					aria-label={copied ? 'Copied' : 'Copy support email'}
					title={copied ? 'Copied' : 'Copy email'}
					onclick={copyEmail}
				>
					{#if copied}<CheckIcon class="size-3.5" />{:else}<CopyIcon class="size-3.5" />{/if}
				</button>
			</div>
			<a role="menuitem" href="/docs" data-sveltekit-reload class="{item} w-full" onclick={() => (open = false)}>
				<BookOpenIcon class="size-3.5 text-muted-foreground" />Documentation
			</a>
			<a role="menuitem" href={ISSUES_URL} target="_blank" rel="noopener" class="{item} w-full" onclick={() => (open = false)}>
				<GithubIcon class="size-3.5 text-muted-foreground" />Report an issue
			</a>
		</div>
	{/if}
</div>
