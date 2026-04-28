import matplotlib.pyplot as plt
import numpy as np
import os

os.makedirs("graphs", exist_ok=True)


# Data from TiKV distributed experiments (high key reuse, readwrite, ValueState)
# All values in nanoseconds

# Batch mode (TiKV)
batch_fetch = np.array([9447048., 2005869., 1598820., 1401410., 1355953., 1443119.,
       1327663., 1331126., 1410473., 1423963., 1312806., 1424523.,
       1854315., 1436093., 1356500., 1261590., 1485923., 1458816.,
       3123409., 1273150., 1665043., 1167661., 1523259., 1369563.,
       1365790., 1179720., 1317053., 1502737., 1417497., 1399803.])
batch_process = np.array([335272., 362640., 366488., 340028., 348564., 344243., 350580.,
       362171., 351855., 351139., 358582., 369658., 653397., 354803.,
       364643., 356700., 363005., 357867., 351352., 346543., 323559.,
       331518., 353425., 334193., 329406., 351606., 323073., 335910.,
       334062., 389659.])
batch_flush = np.array([33875848., 25927522., 15071624., 35758451., 37369149., 32464049.,
       30475390., 32231455., 29749842., 28278740., 24804432., 26351095.,
       33161514., 32000869., 33639309., 30538270., 31696521., 24192623.,
       25082954., 30992985., 24948229., 27437381., 18951044., 20813762.,
       25159041., 27826154., 21928256., 24363673., 34810779., 30600140.])
batch_total = np.array([43978318., 28642065., 17373941., 37824124., 39440034., 34577277.,
       32486618., 34272660., 31841311., 30397898., 26795880., 28470516.,
       36292016., 34130758., 35707427., 32491262., 33919689., 26347271.,
       28899918., 32933947., 27264996., 29259789., 21206512., 22870943.,
       27228872., 29679046., 23881541., 26508421., 36899177., 32743278.])

# Cross-batch mode (TiKV)
cb_fetch = np.array([8179906., 72820., 73347., 81120., 68973., 93307.,
       66666., 77983., 67106., 89526., 62620., 73204.,
       73234., 65633., 71787., 73667., 73086., 70329.,
       68190., 65893., 79746., 66773., 69317., 61990.,
       71394., 53010., 79460., 62194., 75506., 67730.])
cb_process = np.array([255502., 320962., 308908., 302249., 315602., 321250., 331013.,
       309488., 309131., 321988., 319468., 310477., 331761., 310600.,
       317072., 322157., 328616., 320657., 382774., 330448., 308161.,
       335625., 328824., 313080., 308004., 303689., 328179., 303284.,
       305373., 313152.])
cb_flush = np.array([23518967., 24175007., 38911843., 30709401., 25402511., 29939200.,
       27514909., 24706146., 18998997., 38977489., 31062933., 27630566.,
       31011980., 26326199., 22128453., 24324160., 26384452., 23143807.,
       24611147., 30095225., 25820297., 22986848., 18343440., 23339823.,
       26987391., 23427466., 25245055., 31177986., 33243765., 19120114.])
cb_total = np.array([32235350., 24945962., 39663372., 31439399., 26163109., 30708921.,
       28262874., 25466014., 19733906., 39767424., 31781204., 28375007.,
       31774038., 27078603., 22917041., 25098538., 27141300., 23889338.,
       25416058., 30815010., 26578838., 23732186., 19095928., 24082852.,
       27715166., 24110561., 26022516., 31890608., 33985093., 19868406.])

t = np.arange(len(batch_total))

# Stacked horizontal bar - Segment breakdown with avg annotations
strategies = ['Batch\n(TiKV)', 'Cross-Batch\n(TiKV)']
fetch_avg = [np.mean(batch_fetch) / 1e6, np.mean(cb_fetch) / 1e6]
process_avg = [np.mean(batch_process) / 1e6, np.mean(cb_process) / 1e6]
flush_avg = [np.mean(batch_flush) / 1e6, np.mean(cb_flush) / 1e6]
total_avg = [np.mean(batch_total) / 1e6, np.mean(cb_total) / 1e6]

fig, ax = plt.subplots(figsize=(8, 3.5))
b1 = ax.barh(strategies, fetch_avg, label='Fetch', color='#378ADD')
b2 = ax.barh(strategies, process_avg, left=fetch_avg, label='Process', color='#639922')
left2 = [f + p for f, p in zip(fetch_avg, process_avg)]
b3 = ax.barh(strategies, flush_avg, left=left2, label='Flush', color='#EF9F27')

for i, total in enumerate(total_avg):
    ax.text(total + 0.3, i, f'Total: {total:.2f} ms', va='center', fontsize=9, fontweight='bold')

ax.set_xlabel('Average per batch latency (ms)')
ax.set_title('Segment Breakdown: TiKV High Key Reuse (ValueState)')
ax.legend(fontsize=9, loc='upper right')
ax.grid(axis='x', alpha=0.3)
ax.set_xlim(0, max(total_avg) * 1.25)
plt.tight_layout()
plt.savefig('graphs/tikv_segment_breakdown.png', dpi=150)
plt.close()


# Line chart - Fetch time over time
fig, ax = plt.subplots(figsize=(8, 5))
ax.plot(t, batch_fetch / 1e6, label='Batch', color='#3266ad', linewidth=2)
ax.plot(t, cb_fetch / 1e6, label='Cross-Batch', color='#D85A30', linewidth=2)

# Add avg lines (exclude first cold start batch)
batch_fetch_avg = np.mean(batch_fetch[1:]) / 1e6
cb_fetch_avg = np.mean(cb_fetch[1:]) / 1e6
ax.axhline(y=batch_fetch_avg, color='#3266ad', linestyle='--', alpha=0.5)
ax.axhline(y=cb_fetch_avg, color='#D85A30', linestyle='--', alpha=0.5)
ax.text(len(t) - 1, batch_fetch_avg + 0.1, f'Avg: {batch_fetch_avg:.2f} ms',
        color='#3266ad', fontsize=8, ha='right')
ax.text(len(t) - 1, cb_fetch_avg + 0.1, f'Avg: {cb_fetch_avg:.3f} ms',
        color='#D85A30', fontsize=8, ha='right')

ax.set_xlabel('Time (seconds)')
ax.set_ylabel('Fetch Time (ms)')
ax.set_title('Fetch Time Over Time: TiKV High Key Reuse')
ax.legend(fontsize=9)
ax.grid(alpha=0.3)
plt.tight_layout()
plt.savefig('graphs/tikv_fetch_over_time.png', dpi=150)
plt.close()


print("Saved: tikv_segment_breakdown.png, tikv_fetch_over_time.png")