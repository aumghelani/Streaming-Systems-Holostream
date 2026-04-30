import matplotlib.pyplot as plt
import numpy as np
import os

os.makedirs("graphs", exist_ok=True)

# Data from PebbleDB experiments (high key reuse, readwrite, ValueState)

cb_fetch = np.array([1707780. ,  470835.5, 1604662. ,  523452. ,  507178. ,  503081. ,
        438254. ,  530325. ,  485738. ,  485126. ,  514204. ,  472750. ,
        488042. ,  494976. ,  473294. ,  479372. ,  511447. ,  508740. ,
        494568. , 1199484. ,  470148. ,  428408. ,  414044. ,  417439. ,
        404933. ,  410649. ,  393544. ,  406547. ,  419300. ,  422334. ])
cb_process = np.array([ 389174.,  240477.,  848976.,  373102.,  375531.,  387092.,
        385921.,  401389.,  413808.,  405723.,  389643.,  409718.,
        399498.,  404356.,  395750.,  410813.,  398872.,  405670.,
        407988., 1085150.,  372075.,  366352.,  384450.,  390093.,
        370151.,  369386.,  388006.,  375115.,  383052.,  378728.])
cb_flush = np.array([1089913.,  593915., 1199386., 1129471., 1198522., 1223243.,
       1018520., 1124777., 1146528., 1086358., 1140641., 1165054.,
       1254863., 1293442., 1254565., 1243169., 1358884., 1331530.,
       1376027., 1409116., 1254436.,  941809., 1000069., 1017589.,
       1070685., 1112185., 1136578., 1141183., 1168081., 1213600.])
cb_total = np.array([3552726., 1515130., 4176825., 2367646., 2389399., 2460618.,
       2169438., 2380796., 2395430., 2304258., 2385621., 2373362.,
       2478460., 2555349., 2478012., 2470868., 2624027., 2593895.,
       2613562., 4226708., 2418999., 2061928., 2146044., 2146570.,
       2182112., 2204827., 2237090., 2256554., 2282003., 2351415.])

t = np.arange(len(cb_total))

# Segment breakdown 
strategies = ['Cross-Batch\n(PebbleDB)']
fetch_avg  = [np.mean(cb_fetch)   / 1e6]
process_avg = [np.mean(cb_process) / 1e6]
flush_avg  = [np.mean(cb_flush)   / 1e6]
total_avg  = [np.mean(cb_total)   / 1e6]

fig, ax = plt.subplots(figsize=(8, 2.5))
ax.barh(strategies, fetch_avg, label='Fetch', color='#378ADD')
ax.barh(strategies, process_avg, left=fetch_avg, label='Process', color='#639922')
left2 = [f + p for f, p in zip(fetch_avg, process_avg)]
ax.barh(strategies, flush_avg, left=left2, label='Flush', color='#EF9F27')

for i, total in enumerate(total_avg):
    ax.text(total + 0.05, i, f'Total: {total:.2f} ms', va='center', fontsize=9, fontweight='bold')

ax.set_xlabel('Average per-batch latency (ms)')
ax.set_title('Segment Breakdown: PebbleDB High Key Reuse (ValueState, Cross-Batch)')
ax.legend(fontsize=9, loc='upper right')
ax.grid(axis='x', alpha=0.3)
ax.set_xlim(0, max(total_avg) * 1.3)
plt.tight_layout()
plt.savefig('graphs/pebble_crossbatch_segment_breakdown.png', dpi=150)
plt.close()

# Fetch time over time 
fig, ax = plt.subplots(figsize=(8, 4))
ax.plot(t, cb_fetch / 1e6, label='Cross-Batch', color='#D85A30', linewidth=2)

cb_fetch_avg = np.mean(cb_fetch[1:]) / 1e6
ax.axhline(y=cb_fetch_avg, color='#D85A30', linestyle='--', alpha=0.5)
ax.text(len(t) - 1, cb_fetch_avg + 0.02, f'Avg: {cb_fetch_avg:.3f} ms',
        color='#D85A30', fontsize=8, ha='right')

ax.set_xlabel('Time (seconds)')
ax.set_ylabel('Fetch Time (ms)')
ax.set_title('Fetch Time Over Time: PebbleDB High Key Reuse (Cross-Batch)')
ax.legend(fontsize=9)
ax.grid(alpha=0.3)
plt.tight_layout()
plt.savefig('graphs/pebble_crossbatch_fetch_over_time.png', dpi=150)
plt.close()

print("Saved: pebble_crossbatch_segment_breakdown.png, pebble_crossbatch_fetch_over_time.png")
print(f"\nAvg fetch:   {np.mean(cb_fetch)/1e6:.3f} ms")
print(f"Avg process: {np.mean(cb_process)/1e6:.3f} ms")
print(f"Avg flush:   {np.mean(cb_flush)/1e6:.3f} ms")
print(f"Avg total:   {np.mean(cb_total)/1e6:.3f} ms")
