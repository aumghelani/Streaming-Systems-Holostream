import matplotlib.pyplot as plt
import numpy as np
import os

os.makedirs("graphs", exist_ok=True)

# All values in nanoseconds
# PebbleDB, high key reuse, readwrite, ValueState

# Disabled mode
dis_fetch = np.array([2726025., 3272214., 3506140., 3506968., 3662229., 3873753.,
       3606208., 3597603., 3736676., 3606666., 3787425., 1941824.,
       1856356., 3679458., 3794927., 2717527., 3409521., 3302267.,
       3412020., 3473478., 3464597., 3803181., 3692708., 3599583.,
       3654401., 3638157., 1835468., 1794223., 3988959.])
dis_process = np.array([170296., 174352., 178158., 170980., 155370., 175621., 172699.,
       183914., 184665., 226023., 197720.,  98768.,  95747., 176641.,
       171146., 102005., 156307., 158449., 181733., 161208., 172677.,
       158159., 174640., 155804., 155369., 155960.,  80379.,  77328.,
       166928.])
dis_flush = np.array([3691841., 3902081., 4077583., 4092973., 4091546., 3877949.,
       4063407., 3941316., 4023948., 4205578., 4123562., 2201101.,
       2118430., 4320944., 4262265., 3162606., 3877616., 3904123.,
       4108223., 4030974., 3981514., 4160108., 4118442., 4210263.,
       4185438., 4129623., 2013575., 2012090., 4228002.])
dis_total = np.array([7179451., 7938961., 8351535., 8372914., 8531041., 8559611.,
       8446108., 8305855., 8532841., 8625695., 8706051., 4555376.,
       4387817., 8775425., 8832825., 6336345., 8012174., 7944409.,
       8297478., 8250356., 8205887., 8731734., 8587569., 8531382.,
       8587366., 8494008., 4215357., 4161799., 8987918.])

# Batch mode
batch_fetch = np.array([1380204., 3667986., 2156322., 2164106., 2185723., 2322865.,
       2366125., 2165281., 2186920., 2136271., 2006340., 2217016.,
       2079847., 2254789., 2206567., 2170280., 2085561., 2093042.,
       2060032., 2131331., 2244998., 2234927., 4767302., 2013206.,
       2074785., 2000779., 2070381., 2083960., 2429171.])
batch_process = np.array([371729., 359302., 380583., 347245., 355779., 380332., 366201.,
       348011., 374293., 358134., 341058., 338011., 338012., 380425.,
       341849., 347865., 350225., 365480., 344949., 372116., 356813.,
       347610., 370410., 365330., 336911., 346417., 335473., 338173.,
       352928.])
batch_flush = np.array([ 854965.,  919982.,  978391.,  964082.,  943931., 1077584.,
        883013.,  822589.,  928906., 2102159.,  965100., 1013946.,
        959046., 1009777., 1074376.,  968695.,  965147., 1010195.,
       1015426., 1058146., 1106034.,  892943.,  974785.,  865957.,
        924058.,  918108.,  980869.,  962471., 1032125.])
batch_total = np.array([2937123., 5280302., 3846177., 3791909., 3796812., 4104634.,
       3976546., 3659043., 3847043., 4936461., 3651395., 3925963.,
       3681057., 3993766., 3937152., 3821102., 3707512., 3788510.,
       3723001., 3868556., 4033729., 3799118., 6446423., 3567617.,
       3642150., 3567911., 3689279., 3679430., 4137824.])

# Cross-batch mode
cb_fetch = np.array([1785400., 2839790.,  570605.,  567421.,  527148.,  458267.,
        453884.,  497438.,  457065.,  479376.,  458765.,  462568.,
        511472.,  475448.,  493152.,  482844.,  507932.,  411371.,
        439628.,  490562.,  408614.,  415926.,  405665.,  410500.,
        440700.,  434198.,  417289.,  447587.,  408294.])
cb_process = np.array([351760., 833852., 398477., 396685., 385576., 377022., 392577.,
       391875., 411953., 385254., 387633., 414145., 384242., 362219.,
       405125., 386983., 999476., 379082., 390993., 419738., 367418.,
       362044., 404985., 381043., 406491., 395121., 401537., 403903.,
       404233.])
cb_flush = np.array([1046410., 1063710., 1107198., 1089329., 1258937., 1184486.,
       1071738., 1121367., 1091635., 1076596., 1174307., 1229064.,
       1254863., 1293442., 1254565., 1243169., 1358884., 1331530.,
       1376027., 1409116., 1254436.,  941809., 1000069., 1017589.,
       1070685., 1112185., 1136578., 1141183., 1168081.])
cb_total = np.array([3540231., 5118863., 2408537., 2391196., 2493627., 2340572.,
       2270555., 2340639., 2291268., 2306225., 2363732., 2434178.,
       2480600., 2465673., 2478012., 2470868., 2624027., 2593895.,
       2613562., 4226708., 2418999., 2061928., 2146044., 2146570.,
       2182112., 2204827., 2237090., 2256554., 2282003.])

n = min(len(dis_total), len(batch_total), len(cb_total))
dis_fetch   = dis_fetch[:n];   dis_process   = dis_process[:n]
dis_flush   = dis_flush[:n];   dis_total     = dis_total[:n]
batch_fetch = batch_fetch[:n]; batch_process = batch_process[:n]
batch_flush = batch_flush[:n]; batch_total   = batch_total[:n]
cb_fetch    = cb_fetch[:n];    cb_process    = cb_process[:n]
cb_flush    = cb_flush[:n];    cb_total      = cb_total[:n]
t = np.arange(n)

# --- Graph 1: Segment breakdown (all 3 modes) ---
strategies  = ['Disabled\n(PebbleDB)', 'Batch\n(PebbleDB)', 'Cross-Batch\n(PebbleDB)']
fetch_avg   = [np.mean(dis_fetch)/1e6,   np.mean(batch_fetch)/1e6,   np.mean(cb_fetch)/1e6]
process_avg = [np.mean(dis_process)/1e6, np.mean(batch_process)/1e6, np.mean(cb_process)/1e6]
flush_avg   = [np.mean(dis_flush)/1e6,   np.mean(batch_flush)/1e6,   np.mean(cb_flush)/1e6]
total_avg   = [np.mean(dis_total)/1e6,   np.mean(batch_total)/1e6,   np.mean(cb_total)/1e6]

fig, ax = plt.subplots(figsize=(8, 4))
ax.barh(strategies, fetch_avg, label='Fetch', color='#378ADD')
ax.barh(strategies, process_avg, left=fetch_avg, label='Process', color='#639922')
left2 = [f + p for f, p in zip(fetch_avg, process_avg)]
ax.barh(strategies, flush_avg, left=left2, label='Flush', color='#EF9F27')
for i, total in enumerate(total_avg):
    ax.text(total + 0.05, i, f'Total: {total:.2f} ms', va='center', fontsize=9, fontweight='bold')
ax.set_xlabel('Average per-batch latency (ms)')
ax.set_title('Segment Breakdown: PebbleDB High Key Reuse (ValueState)')
ax.legend(fontsize=9, loc='upper right')
ax.grid(axis='x', alpha=0.3)
ax.set_xlim(0, max(total_avg) * 1.3)
plt.tight_layout()
plt.savefig('graphs/pebble_all_segment_breakdown.png', dpi=150)
plt.close()

# --- Graph 2: Fetch time over time ---
fig, ax = plt.subplots(figsize=(8, 4))
ax.plot(t, dis_fetch/1e6,   label='Disabled',    color='#888888', linewidth=2)
ax.plot(t, batch_fetch/1e6, label='Batch',        color='#3266ad', linewidth=2)
ax.plot(t, cb_fetch/1e6,    label='Cross-Batch',  color='#D85A30', linewidth=2)

for arr, color, label in [
    (dis_fetch,   '#888888', 'Disabled'),
    (batch_fetch, '#3266ad', 'Batch'),
    (cb_fetch,    '#D85A30', 'Cross-Batch'),
]:
    avg = np.mean(arr[2:])/1e6
    ax.axhline(y=avg, color=color, linestyle='--', alpha=0.5)
    ax.text(n-1, avg+0.05, f'Avg: {avg:.3f} ms', color=color, fontsize=8, ha='right')

ax.set_xlabel('Time (seconds)')
ax.set_ylabel('Fetch Time (ms)')
ax.set_title('Fetch Time Over Time: PebbleDB High Key Reuse')
ax.legend(fontsize=9)
ax.grid(alpha=0.3)
plt.tight_layout()
plt.savefig('graphs/pebble_all_fetch_over_time.png', dpi=150)
plt.close()

# --- Graph 3: Total batch time over time ---
fig, ax = plt.subplots(figsize=(8, 4))
ax.plot(t, dis_total/1e6,   label='Disabled',   color='#888888', linewidth=2)
ax.plot(t, batch_total/1e6, label='Batch',       color='#3266ad', linewidth=2)
ax.plot(t, cb_total/1e6,    label='Cross-Batch', color='#D85A30', linewidth=2)
ax.set_xlabel('Time (seconds)')
ax.set_ylabel('Total Batch Time (ms)')
ax.set_title('Total Batch Time Over Time: PebbleDB High Key Reuse')
ax.legend(fontsize=9)
ax.grid(alpha=0.3)
plt.tight_layout()
plt.savefig('graphs/pebble_all_total_over_time.png', dpi=150)
plt.close()

print("Saved: pebble_all_segment_breakdown.png, pebble_all_fetch_over_time.png, pebble_all_total_over_time.png")
