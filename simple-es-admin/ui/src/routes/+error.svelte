<script lang="ts">
	import { page } from '$app/state';
</script>

<h1>{page.status === 404 ? 'There is no such page' : 'Something went wrong'}</h1>
<p>{page.error?.message}</p>
<p><a href="#/">Start page</a></p>
