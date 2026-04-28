import matplotlib.pyplot as plt
import numpy as np
import os


os.makedirs("graphs", exist_ok=True)
# Chart 1: Bar chart - Avg TotalBatchTime (ms), read-write operator
ce_high = np.array([752231.5,201740,202622,400865,194798,212881,219951,191863,210007,
    190723,193243,202040,195743,200649,208803,235919,200878,223222,200488,
    204980,190559,191445,200291,191903,205344,406448,303852,209428,213090])
cd_high = np.array([1488944,1537036,1578525,2512083,1550179,1581686,1567890,1632287,
    1537193,1558103,1585244,2679712,1581807,1557915,1631324,1591052,2127134,
    1562752,1502715,1739177,1553132,1564398,1560562,1704724,1536255,1553175,
    1569497,2459198,1651708])
ce_low = np.array([854843,1317566,1396845,1526386,1577153,1927894,2629625,1445733,
    1604493,2232684,2228319,1958871,3040967,2402834,1981029,2031609,2123605,
    3330713,2516780,2481915,2226556,2197431,2440147,2258117,2994821,2635886,
    2540765,2499612,2491199])
cd_low = np.array([1395612.5,1530540,1587307,1581909,1693985,2109485,1911187,1867845,
    2545384,1986903,2050999,2035185,2433498,2154572,2048149,2248977,2193653,
    2302040,2445437,2667104,2678442,2397579,3286047,2731215,2542621,2789333,
    2890164,3154916,2941157])

labels = ['High key reuse\n', 'Low key reuse\n']
ce_avg = [np.nanmean(ce_high)/1e6, np.nanmean(ce_low)/1e6]
cd_avg = [np.nanmean(cd_high)/1e6, np.nanmean(cd_low)/1e6]

x = np.arange(len(labels))
w = 0.3
fig, ax = plt.subplots(figsize=(7, 4))
bars1 = ax.bar(x - w/2, ce_avg, w, label='Cache Enabled', color='#3266ad')
bars2 = ax.bar(x + w/2, cd_avg, w, label='Cache Disabled', color='#D85A30')
for b in bars1:
    ax.text(b.get_x()+b.get_width()/2, b.get_height()+0.02, f'{b.get_height():.2f}', ha='center', fontsize=9)
for b in bars2:
    ax.text(b.get_x()+b.get_width()/2, b.get_height()+0.02, f'{b.get_height():.2f}', ha='center', fontsize=9)
ax.set_ylabel('Avgerage Total Per Batch Time (ms)')
ax.set_title('Cache Disabled vs Enabled (ValueState, StatefulMap)')
ax.set_xticks(x)
ax.set_xticklabels(labels)
ax.legend()
ax.grid(axis='y', alpha=0.3)
plt.tight_layout()
plt.savefig('graphs/valueState_bar.png', dpi=150)
plt.close()

# Chart 2: Line chart - Append-only ListState, high reuse, all 3
ce_append = np.array([302697,500143,693126,1607779,960561,2545669,1508992,3186609,3163686,
    3677174,4326071,4208321,5318870,5723009,6131284,6380406,7284546,8083241,
    9651964,10178886,10385793,12412215,11904018,14731631,15034162,14959282,
    17138667,17963574,18729053]) / 1e6

cd_append = np.array([8662539,23338394,37787639,53478527,74151578,82000000,97331325,
    119528563,148606001,173575953,203081959,228711998,267713342,299471991,
    333549243,370803876,411792081,455200430,494255340,545968674,595937720,
    650967413,705520082,760952098,820874214,879546664,947031885,1010459030,
    1070000000]) / 1e6

wo_append = np.array([971218,1650083,1092052,951658,1285122,1264237,1227809,1258736,
    2039487,1458735,1602618,1095250,1018937,1007583,1089150,1191369,1352366,
    976911,1036917,991116,971308,1061763,1044202,989186,1009755,993047,
    1050114,2197603,1034054]) / 1e6

t = np.arange(len(ce_append))

fig, ax = plt.subplots(figsize=(8, 5))
ax.plot(t, ce_append, label='Cache Enabled', color='#3266ad', linewidth=2)
ax.plot(t, cd_append, label='Cache Disabled (w/o Write Only)', color='#D85A30', linewidth=2)
ax.plot(t, wo_append, label='Cache Disabled + Write Only', color='#1D9E75', linewidth=2)
ax.set_xlabel('Time (seconds)')
ax.set_ylabel('Average per batch latency (ms)')
ax.set_title('Append only ListState, High Key Reuse')
ax.legend(fontsize=9)
ax.grid(alpha=0.3)
plt.tight_layout()
plt.savefig('graphs/appendonly_all3.png', dpi=150)
plt.close()


# Chart 3: Line chart - Cache enabled vs WriteOnly only
fig, ax = plt.subplots(figsize=(8, 5))
ax.plot(t, ce_append, label='Cache Enabled', color='#3266ad', linewidth=2)
ax.plot(t, wo_append, label='Cache Disabled + Write Only', color='#1D9E75', linewidth=2)
ax.set_xlabel('Time (seconds)')
ax.set_ylabel('Avgerage per batch latency (ms)')
ax.set_title('Cache Enabled W/Write Only vs Disabled W/Write Only)')
ax.legend(fontsize=9)
ax.grid(alpha=0.3)
plt.tight_layout()
plt.savefig('graphs/appendonly_Enabled_vs_Disabled.png', dpi=150)
plt.close()

# Chart 4: Stacked bar - Segment breakdown, high reuse read-write
ce_fetch = np.array([307162.5,49106,45438,74589,36572,51647,53592,39920,48122,39885,
    40238,52519,42707,43609,50010,65963,41555,63246,51135,56981,46833,41655,
    46311,41967,57064,40050,74270,45387,45094])
ce_process = np.array([118459,61388,68019,121962,58685,67427,63625,62792,60412,62058,
    60988,60768,60554,61467,65399,65428,59558,60842,61434,57982,57901,58468,
    58390,58791,57567,58387,59111,62102,60245])
ce_flush = np.array([144934,17478,17095,45226,17946,16893,22697,14703,21462,16660,
    14844,14917,14699,20134,16182,18485,18527,22883,15597,15691,15754,21098,
    21515,15003,16274,23015,17608,16628,15136])

cd_fetch = np.array([601609.5,590326,598455,1099524,568607,613462,573834,635633,609964,
    600455,585531,1410460,567967,595164,586729,582840,769294,576708,582284,
    731903,605535,600582,595133,703197,591727,598079,606804,1227909,609345])
cd_process = np.array([32619,35899,38459,35979,32264,33648,36326,34773,33443,33564,
    34374,34319,31221,31385,33108,33601,44031,33440,31017,32416,31205,30393,
    30197,32221,30542,31232,30718,36773,31106])
cd_flush = np.array([693938,745885,766563,1130719,759220,759305,783221,792717,728766,
    754765,750078,902505,819140,763438,780724,779297,1082357,745387,726624,
    780189,740418,769966,772382,802744,745149,759861,748954,1013423,793558])

strategies = ['Cache Enabled\n(High Key Reuse)', 'Cache Disabled\n(High Key Reuse)']
fetch_avg =   [np.mean(ce_fetch)/1e6, np.mean(cd_fetch)/1e6]
process_avg = [np.mean(ce_process)/1e6, np.mean(cd_process)/1e6]
flush_avg =   [np.mean(ce_flush)/1e6, np.mean(cd_flush)/1e6]

fig, ax = plt.subplots(figsize=(7, 3.5))
b1 = ax.barh(strategies, fetch_avg, label='Fetch', color='#378ADD')
b2 = ax.barh(strategies, process_avg, left=fetch_avg, label='Process', color='#639922')
left2 = [f+p for f,p in zip(fetch_avg, process_avg)]
b3 = ax.barh(strategies, flush_avg, left=left2, label='Flush', color='#EF9F27')
ax.set_xlabel('Average per batch latency (ms)')
ax.set_title('Segment breakdown: High Key Reuse')
ax.legend(fontsize=9, loc='lower right')
ax.grid(axis='x', alpha=0.3)
plt.tight_layout()
plt.savefig('graphs/segment_breakdown_high.png', dpi=150)
plt.close()

# Stacked bar - Segment breakdown, LOW key reuse read-write
# Data from: cacheEnabledLowReuse.txt, cacheDisabledLowReuse.txt
ce_fetch_low = np.array([409494,761089,815287,907967,905179,1216005,950659,924451,1113256,
    1747346,1663035,1393974,2166371,1638895,1425636,1492456,1597962,1463461,
    1578069,1881286,1602078,1655050,1918574,1626880,1969202,2194103,2004913,
    2047046,1974796])
ce_process_low = np.array([58769,64455,63914,77190,59413,101412,63892,62240,86886,64131,
    64618,63895,383157,62374,64238,62453,61696,122670,147954,62512,62017,
    76302,62861,62042,90199,61582,74642,62358,61838])
ce_flush_low = np.array([321567,410684,439444,444913,502083,510864,1536405,389526,335441,
    336269,384873,425386,391327,620723,419652,407212,395192,1673404,718272,
    461382,493314,394407,386552,498164,805384,287008,387057,319757,385762])

cd_fetch_low = np.array([444582.5,524554,577653,554564,727269,960900,871165,848974,1154379,
    922636,947979,977343,1164154,1035460,1093963,1246279,1186780,1260486,
    1375030,1580046,1556456,1369496,1588797,1572769,1459630,1722789,1780369,
    1982424,1833121])
cd_process_low = np.array([33842.5,35735,36191,38282,36405,63398,45060,37097,51794,35014,
    41333,33351,41022,38653,34685,37284,35780,35946,34806,35074,41425,35035,
    36384,50991,35108,35124,35553,38990,35958])
cd_flush_low = np.array([753609,795701,805283,806435,754865,885882,821935,810833,1072584,
    850533,886953,858779,940991,906666,757222,788044,803341,830425,824215,
    885291,898299,824886,1468487,919088,868603,856599,897193,954678,901619])

strategies_low = ['Cache Enabled\n(Low Reuse)', 'Cache Disabled\n(Low Reuse)']
fetch_avg_low =   [np.mean(ce_fetch_low)/1e6, np.mean(cd_fetch_low)/1e6]
process_avg_low = [np.mean(ce_process_low)/1e6, np.mean(cd_process_low)/1e6]
flush_avg_low =   [np.mean(ce_flush_low)/1e6, np.mean(cd_flush_low)/1e6]

fig, ax = plt.subplots(figsize=(7, 3.5))
b1 = ax.barh(strategies_low, fetch_avg_low, label='Fetch', color='#378ADD')
b2 = ax.barh(strategies_low, process_avg_low, left=fetch_avg_low, label='Process', color='#639922')
left2_low = [f+p for f,p in zip(fetch_avg_low, process_avg_low)]
b3 = ax.barh(strategies_low, flush_avg_low, left=left2_low, label='Flush', color='#EF9F27')
ax.set_xlabel('Average per batch latency (ms)')
ax.set_title('Segment breakdown: Low Key Reuse')
ax.legend(fontsize=9, loc='lower right')
ax.grid(axis='x', alpha=0.3)
plt.tight_layout()
plt.savefig('graphs/segment_breakdown_low.png', dpi=150)
plt.close()

print("Successfulyl saved! valueState_bar.png, appendonly_all3.png, appendonly_Enabled_vs_Disabled.png, segment_breakdown_high.png, segment_breakdown_low.png")
