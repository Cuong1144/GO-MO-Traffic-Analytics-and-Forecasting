"""Render the published CSVs without loading the model or traffic data."""
import csv
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

root = Path(__file__).resolve().parent
with (root/'horizons.csv').open(encoding='utf8') as f:
    rows = list(csv.DictReader(f))
fig, axes = plt.subplots(1,2,figsize=(11,4.2))
fig.subplots_adjust(left=.07,right=.975,top=.76,bottom=.21,wspace=.23)
navy,green,orange = '#153451','#00786F','#B95518'
fig.text(.07,.90,'Madrid  /  Sai số dự báo theo thời hạn',size=17,weight='bold',color=navy)
fig.text(.07,.825,'Tháng 3–4/2024     •     5.845 cửa sổ     •     MAE càng thấp càng tốt',color=navy)
for ax,target,title in zip(axes,['flow','occupancy'],['Lưu lượng (xe/giờ)','Độ chiếm dụng (điểm %)']):
    x = list(range(15,181,15))
    model,ref = [],[]
    for h in x:
        group = {r['method']:float(r['mae']) for r in rows if r['target']==target and int(r['minutes'])==h}
        model.append(group.pop('M10'))
        ref.append(min(group.values()))
    ax.set_title(title,loc='left',color=navy,size=11,weight='bold')
    for y,color,label in [(model,green,'M10'),(ref,orange,'Baseline tốt nhất tại từng mốc')]:
        ax.plot(x,y,'o-',ms=4,lw=2.4,color=color,label=label)
        for i in [0,-1]:
            ax.annotate(f'{y[i]:.2f}'.replace('.',','),(x[i],y[i]),xytext=(-10 if i==0 else 0,9 if color==orange else -16),
                        textcoords='offset points',ha='center',color=color,weight='bold',size=9)
    ax.set_xticks(x)
    ax.margins(y=.19,x=.065)
    ax.grid(axis='y',color='#E1E8EF')
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0,colors=navy,labelsize=9,pad=5)
    ax.set_xlabel('Thời hạn dự báo (phút)',color=navy)
fig.legend(*axes[0].get_legend_handles_labels(),loc='lower center',ncol=2,frameon=False)
fig.savefig(root/'horizons.png',dpi=125)
