// LogicPot ring solver v3: TRUE parallel tempering + elite injection/kick +
// polish + confidence free-set bursts. (v2 "logicpot-ring-pt.c" was single-
// replica SA/tabu/LNS despite the name: no replicas, no exchange.)
//
// Balanced graph partition: N nodes -> K parts, each <= CAP, minimize intra
// weight. Soft capacity: energy E = cost + LAM * sum_p max(0,sz_p-CAP)^2.
//
// PT core: R replicas on a geometric temperature ladder. Each replica runs
// heat-bath (Gibbs) single-vertex updates: P(v->p) ~ exp(-dE_p/T) with
// dE from conn[v][p] + LAM*dpen, via per-replica lookup tables (conn and
// penalty diffs are integers). Adjacent replicas attempt config exchange
// with prob min(1, exp((beta_i-beta_j)*(E_i-E_j))) after every sweep round.
// Elite injection: coldest replica periodically reset to global best, mid
// replicas get best+kick. Polish: best-improvement move+swap descent on
// copies of promising replicas. Free-set bursts (30% of time): freeze
// confident vertices of the incumbent (gap = 2nd-best conn - own conn),
// re-anneal only the uncertain subset (or 2-3 whole parts) with restricted
// Gibbs, then repair+polish. Coordinated multi-vertex moves that single
// SA/tabu cannot make are the point.
//
// Usage: logicpot-ring-pt3 <budget_s> <edges.txt> <out.txt> <seed> <mode> [start.txt]
//   mode: fresh | elite | greedy | mixed (elite->fresh->elite phases)   (CLI-compatible with v2 / pipeline)
// Env: PT_R (14) PT_TMIN PT_TMAX LAM (4) PT_FREE_FRAC (0.2) PT_INJECT_S (20)
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <math.h>
#include <time.h>

static int N, K, CAP, M;
static int *ea, *eb, *ew;
static int *adj_off, *adj_to, *adj_w, *deg_;
static short *Wmat;
static unsigned long long rs;
static inline unsigned rn(){ rs^=rs<<13; rs^=rs>>7; rs^=rs<<17; return (unsigned)(rs>>32); }
static inline int rnd(int n){ return (int)(((unsigned long long)rn()*(unsigned)n)>>32); }
static inline double rndd(){ return (rn()>>8)*(1.0/16777216.0); }
static struct timespec T00;
static double now_s(){ struct timespec t; clock_gettime(CLOCK_MONOTONIC,&t);
  return (t.tv_sec-T00.tv_sec)+(t.tv_nsec-T00.tv_nsec)/1e9; }
static double LAM = 4.0;
static int *pen_tab; // pen_tab[sz] = max(0,sz-CAP)^2

typedef struct { int *asg, *sz, *conn; long cost; long pen; } Rep;
static void rep_alloc(Rep*r){ r->asg=malloc(N*sizeof(int)); r->sz=calloc(K,sizeof(int));
  r->conn=calloc((size_t)N*K,sizeof(int)); r->cost=0; r->pen=0; }
static void rebuild(Rep*r){
  memset(r->sz,0,K*sizeof(int)); memset(r->conn,0,(size_t)N*K*sizeof(int)); r->cost=0;
  for(int v=0;v<N;v++) r->sz[r->asg[v]]++;
  for(int i=0;i<M;i++){ int a=ea[i],b=eb[i],w=ew[i];
    r->conn[a*K+r->asg[b]]+=w; r->conn[b*K+r->asg[a]]+=w;
    if(r->asg[a]==r->asg[b]) r->cost+=w; }
  r->pen=0; for(int p=0;p<K;p++) r->pen+=pen_tab[r->sz[p]];
}
static int feasible(Rep*r){ return r->pen==0; }
static double energy(Rep*r){ return r->cost + LAM*(double)r->pen; }
static inline void domove(Rep*r,int v,int p){
  int c=r->asg[v]; if(c==p) return;
  r->cost += r->conn[v*K+p]-r->conn[v*K+c];
  r->pen += pen_tab[r->sz[c]-1]-pen_tab[r->sz[c]] + pen_tab[r->sz[p]+1]-pen_tab[r->sz[p]];
  for(int i=adj_off[v];i<adj_off[v+1];i++){ int u=adj_to[i],w=adj_w[i];
    r->conn[u*K+c]-=w; r->conn[u*K+p]+=w; }
  r->asg[v]=p; r->sz[c]--; r->sz[p]++;
}
static inline int wbet(int v,int u){ return Wmat[v*N+u]; }
static inline void doswap(Rep*r,int v,int u){
  int a=r->asg[v], b=r->asg[u]; if(a==b) return;
  int w=wbet(v,u);
  r->cost += (r->conn[v*K+b]-w-r->conn[v*K+a]) + (r->conn[u*K+a]-w-r->conn[u*K+b]);
  for(int i=adj_off[v];i<adj_off[v+1];i++){ int x=adj_to[i],ww=adj_w[i];
    r->conn[x*K+a]-=ww; r->conn[x*K+b]+=ww; }
  r->asg[v]=b;
  for(int i=adj_off[u];i<adj_off[u+1];i++){ int x=adj_to[i],ww=adj_w[i];
    r->conn[x*K+b]-=ww; r->conn[x*K+a]+=ww; }
  r->asg[u]=a;
}

static const char *OUTPATH=NULL;
static long g_best; static int *g_best_asg; static double g_best_t=0;
static long g_basin; static int *g_basin_asg; // best of current phase (burst/inject source)
static void write_out(int*asg){ if(!OUTPATH) return;
  FILE*o=fopen(OUTPATH,"w"); if(!o) return;
  for(int i=0;i<N;i++) fprintf(o,"%d%c",asg[i],i==N-1?'\n':' ');
  fclose(o); }
static void consider(Rep*r){
  if(r->pen==0 && r->cost<g_basin){ g_basin=r->cost;
    memcpy(g_basin_asg,r->asg,N*sizeof(int)); }
  if(r->pen==0 && r->cost<g_best){ g_best=r->cost; g_best_t=now_s();
    memcpy(g_best_asg,r->asg,N*sizeof(int)); write_out(g_best_asg);
    static double last_print=-9;
    if(now_s()-last_print>=1.0){ last_print=now_s();
      printf("  newbest %ld t=%.1f\n",g_best,now_s()); fflush(stdout); } }
}
static inline void consider_fast(Rep*r){ // hot path: branch only
  if(r->pen==0 && (r->cost<g_best || r->cost<g_basin)) consider(r);
}

static void greedy(Rep*r, double noise, double bal){
  int *order=malloc(N*sizeof(int)); double *key=malloc(N*sizeof(double));
  for(int v=0;v<N;v++){ order[v]=v; long s=0;
    for(int i=adj_off[v];i<adj_off[v+1];i++) s+=adj_w[i];
    key[v]=s + rndd()*noise; }
  for(int i=0;i<N;i++) for(int j=i+1;j<N;j++)
    if(key[order[j]]>key[order[i]]){ int t=order[i];order[i]=order[j];order[j]=t; }
  memset(r->sz,0,K*sizeof(int)); memset(r->conn,0,(size_t)N*K*sizeof(int));
  for(int oi=0;oi<N;oi++){ int v=order[oi], bp=0; double bc=1e18;
    for(int p=0;p<K;p++){ if(r->sz[p]>=CAP) continue;
      double c=r->conn[v*K+p] + bal*r->sz[p] + rndd()*noise*0.05;
      if(c<bc){ bc=c; bp=p; } }
    r->asg[v]=bp; r->sz[bp]++;
    for(int i=adj_off[v];i<adj_off[v+1];i++) r->conn[adj_to[i]*K+bp]+=adj_w[i];
  }
  free(order); free(key); rebuild(r);
}

static void repair(Rep*r){
  for(int iter=0;iter<10000;iter++){
    int over=-1; for(int p=0;p<K;p++) if(r->sz[p]>CAP) over=p;
    if(over<0) return;
    int bv=-1,bp=-1,bd=1<<30;
    for(int v=0;v<N;v++){ if(r->asg[v]!=over) continue;
      for(int p=0;p<K;p++){ if(p==over||r->sz[p]>=CAP) continue;
        int d=r->conn[v*K+p]-r->conn[v*K+over];
        if(d<bd){ bd=d; bv=v; bp=p; } } }
    if(bv<0) return;
    domove(r,bv,bp);
  }
}

// Best-improvement descent: feasible moves, then swaps, to local optimum.
static void polish(Rep*r){
  int improved=1, guard=0;
  while(improved && guard++<300){
    improved=0;
    int bv=-1,bp=-1,bd=0;
    for(int v=0;v<N;v++){ int c=r->asg[v];
      for(int p=0;p<K;p++){ if(p==c||r->sz[p]>=CAP) continue;
        int d=r->conn[v*K+p]-r->conn[v*K+c];
        if(d<bd){ bd=d; bv=v; bp=p; } } }
    if(bv>=0){ domove(r,bv,bp); improved=1; continue; }
    int bu=-1; bd=0;
    for(int v=0;v<N;v++){ int a=r->asg[v]; int cv=r->conn[v*K+a];
      if(cv==0) continue;
      for(int u=v+1;u<N;u++){ int b=r->asg[u]; if(b==a) continue;
        int cu=r->conn[u*K+b]; if(cu==0 && cv<3) continue;
        int w=wbet(v,u);
        int d=(r->conn[v*K+b]-w-cv)+(r->conn[u*K+a]-w-cu);
        if(d<bd){ bd=d; bv=v; bu=u; } } }
    if(bu>=0){ doswap(r,bv,bu); improved=1; }
  }
}

// ---- Gibbs (heat-bath) step with lookup tables for a given temperature ----
#define CTAB 160          // conn diff 0..CTAB-1
#define PTAB 96           // dpen -48..47
typedef struct { double ct[CTAB]; double pt[PTAB]; } GibbsTab;
static void gibbs_tab_init(GibbsTab*g,double T){
  for(int i=0;i<CTAB;i++) g->ct[i]=exp(-i/T);
  for(int i=0;i<PTAB;i++) g->pt[i]=exp(-LAM*(i-48)/T);
}
static long g_props=0, g_moves=0;
static inline void gibbs_step(Rep*r,int v,GibbsTab*g){
  int cur=r->asg[v];
  int *cv=&r->conn[v*K];
  int mn=cv[0]; for(int p=1;p<K;p++) if(cv[p]<mn) mn=cv[p];
  int pen_cur = pen_tab[r->sz[cur]-1]-pen_tab[r->sz[cur]];
  double w[64]; double sum=0;
  for(int p=0;p<K;p++){
    int d=cv[p]-mn; if(d>=CTAB) d=CTAB-1;
    double wp=g->ct[d];
    if(p!=cur){
      int dpen=pen_cur + pen_tab[r->sz[p]+1]-pen_tab[r->sz[p]];
      int idx=dpen+48; if(idx<0)idx=0; if(idx>=PTAB)idx=PTAB-1;
      wp*=g->pt[idx];
    }
    w[p]=wp; sum+=wp;
  }
  double x=rndd()*sum; int p=0;
  while(p<K-1 && (x-=w[p])>0) p++;
  g_props++;
  if(p!=cur){ domove(r,v,p); g_moves++; consider_fast(r); }
}
// pick a vertex, biased to conflicted (own conn > 0)
static inline int pick_v(Rep*r){
  int v=rnd(N);
  for(int t=0;t<5 && r->conn[v*K+r->asg[v]]==0;t++) v=rnd(N);
  return v;
}

static double SWAP_P=0.15;
static inline void swap_step(Rep*r,GibbsTab*g){
  int v=pick_v(r); int a=r->asg[v];
  int u=rnd(N); for(int t=0;t<5 && r->asg[u]==a;t++) u=rnd(N);
  int b=r->asg[u]; if(b==a) return;
  int w=wbet(v,u);
  int d=(r->conn[v*K+b]-w-r->conn[v*K+a])+(r->conn[u*K+a]-w-r->conn[u*K+b]);
  g_props++;
  if(d<=0 || rndd()<g->ct[d>=CTAB?CTAB-1:d]){ doswap(r,v,u); g_moves++; consider_fast(r); }
}
// ---- PT ensemble ----
static int R; static double *temps; static Rep *reps; static GibbsTab *gtabs;
static long ex_try=0, ex_acc=0;
static void pt_run(double seconds){
  double tend=now_s()+seconds;
  int parity=0;
  while(now_s()<tend){
    for(int i=0;i<R;i++){
      Rep*r=&reps[i];
      for(int s=0;s<N;s++){ if(rndd()<SWAP_P) swap_step(r,&gtabs[i]);
        else gibbs_step(r,pick_v(r),&gtabs[i]); }
    }
    // replica exchange on adjacent pairs, alternating parity
    for(int i=parity;i+1<R;i+=2){
      ex_try++;
      double dbeta=1.0/temps[i]-1.0/temps[i+1];
      double dE=energy(&reps[i])-energy(&reps[i+1]);
      double loga=dbeta*dE;
      if(loga>=0 || rndd()<exp(loga)){
        Rep tmp=reps[i]; reps[i]=reps[i+1]; reps[i+1]=tmp; ex_acc++;
      }
    }
    parity^=1;
  }
}
static void polish_replica(int i){
  Rep tmp; rep_alloc(&tmp);
  memcpy(tmp.asg,reps[i].asg,N*sizeof(int)); rebuild(&tmp);
  repair(&tmp); polish(&tmp); consider(&tmp);
  free(tmp.asg); free(tmp.sz); free(tmp.conn);
}
static void kick(Rep*r,int q){ // gentle kick: q conflicted vertices to a
  // low-conn part (2nd-best-ish), cost bump tens not hundreds
  for(int i=0;i<q;i++){ int v=pick_v(r); int cur=r->asg[v];
    int bp=cur,bc=1<<30;
    for(int p=0;p<K;p++){ if(p==cur) continue;
      int c=r->conn[v*K+p]+rnd(9); if(c<bc){bc=c;bp=p;} }
    domove(r,v,bp); }
}
static void set_rep(int i,int*asg){ memcpy(reps[i].asg,asg,N*sizeof(int)); rebuild(&reps[i]); }

// ---- confidence free-set burst from incumbent ----
static int burst_no=0;
static void free_burst(double seconds){
  if(g_basin>=(1L<<59)) return;
  burst_no++;
  Rep r; rep_alloc(&r);
  memcpy(r.asg,g_basin_asg,N*sizeof(int)); rebuild(&r);
  int *gap=malloc(N*sizeof(int));
  for(int v=0;v<N;v++){ int cur=r.asg[v], second=1<<30;
    for(int p=0;p<K;p++) if(p!=cur && r.conn[v*K+p]<second) second=r.conn[v*K+p];
    gap[v]=second-r.conn[v*K+cur]; }
  int *freev=malloc(N*sizeof(int)); int nf=0;
  int kind=burst_no%4;
  if(kind==2){ // whole 2-3 parts free
    int np=2+rnd(2); int parts[3],got=0;
    while(got<np){ int p=rnd(K),dup=0;
      for(int i=0;i<got;i++) if(parts[i]==p) dup=1;
      if(!dup) parts[got++]=p; }
    for(int v=0;v<N;v++){ int in=0;
      for(int i=0;i<np;i++) if(r.asg[v]==parts[i]) in=1;
      if(in) freev[nf++]=v; }
  } else {
    int target = kind==0? 150+rnd(70) : kind==1? 230+rnd(70) : 110+rnd(60);
    // threshold by gap quantile: count gaps <= thr
    int thr=0;
    for(thr=0;thr<40;thr++){ int c=0;
      for(int v=0;v<N;v++) if(gap[v]<=thr) c++;
      if(c>=target) break; }
    for(int v=0;v<N;v++) if(gap[v]<=thr) freev[nf++]=v;
    // sprinkle random confident vertices for connectivity of the subproblem
    for(int i=0;i<25;i++){ int v=rnd(N); int dup=0;
      for(int j=0;j<nf;j++) if(freev[j]==v) dup=1;
      if(!dup) freev[nf++]=v; }
  }
  // restricted Gibbs anneal on free set only, reheating cycles
  double tend=now_s()+seconds, t0=now_s();
  double T0=0.75+rndd()*0.55, T1=0.03;
  long before=g_basin;
  while(now_s()<tend){
    double frac=(now_s()-t0)/seconds; if(frac>1) frac=1;
    // two reheats: sawtooth in log T
    double ph=frac*2.0; ph=ph-(int)ph; if(frac>0.97) ph=1.0;
    double T=T0*pow(T1/T0,ph);
    GibbsTab g; gibbs_tab_init(&g,T);
    for(int b=0;b<20000;b++){
      if(rndd()<SWAP_P){ // swap within free set
        int v=freev[rnd(nf)], u=freev[rnd(nf)];
        int a=r.asg[v], bb=r.asg[u]; if(a==bb) continue;
        int w=wbet(v,u);
        int d=(r.conn[v*K+bb]-w-r.conn[v*K+a])+(r.conn[u*K+a]-w-r.conn[u*K+bb]);
        g_props++;
        if(d<=0 || rndd()<g.ct[d>=CTAB?CTAB-1:d]){ doswap(&r,v,u); g_moves++; consider_fast(&r); }
      } else gibbs_step(&r,freev[rnd(nf)],&g);
    }
  }
  repair(&r); polish(&r); consider(&r);
  printf("  burst %d kind %d free %d basin %ld global %ld%s t=%.0f\n",burst_no,kind,nf,
         g_basin, g_best, g_basin<before?" IMPROVED":"", now_s()); fflush(stdout);
  free(gap); free(freev); free(r.asg); free(r.sz); free(r.conn);
}

int main(int argc,char**argv){
  clock_gettime(CLOCK_MONOTONIC,&T00);
  if(argc<6){ fprintf(stderr,"usage: %s budget edges out seed mode [start]\n",argv[0]); return 2; }
  double budget=atof(argv[1]);
  const char*edges=argv[2]; OUTPATH=argv[3];
  rs=strtoull(argv[4],0,10)*2654435761ULL+88172645463325252ULL;
  const char*mode=argv[5];
  const char*start=(argc>6)?argv[6]:NULL;
  if(getenv("LAM")) LAM=atof(getenv("LAM"));
  if(getenv("PT_SWAP_P")) SWAP_P=atof(getenv("PT_SWAP_P"));
  R=getenv("PT_R")?atoi(getenv("PT_R")):14; if(R<2)R=2; if(R>32)R=32;
  double free_frac=getenv("PT_FREE_FRAC")?atof(getenv("PT_FREE_FRAC")):0.20;
  double inject_s=getenv("PT_INJECT_S")?atof(getenv("PT_INJECT_S")):20.0;
  int elite=!strcmp(mode,"elite")||!strcmp(mode,"mixed");
  int mixed=!strcmp(mode,"mixed");

  FILE*f=fopen(edges,"r"); if(!f){ perror("edges"); return 2; }
  if(fscanf(f,"%d %d %d %d",&N,&K,&CAP,&M)!=4){ fprintf(stderr,"bad header\n"); return 2; }
  ea=malloc(M*sizeof(int)); eb=malloc(M*sizeof(int)); ew=malloc(M*sizeof(int));
  deg_=calloc(N,sizeof(int));
  for(int i=0;i<M;i++){ int a,b,w; if(fscanf(f,"%d %d %d",&a,&b,&w)!=3){M=i;break;}
    ea[i]=a;eb[i]=b;ew[i]=w; deg_[a]++; deg_[b]++; }
  fclose(f);
  adj_off=malloc((N+1)*sizeof(int)); adj_off[0]=0;
  for(int v=0;v<N;v++) adj_off[v+1]=adj_off[v]+deg_[v];
  adj_to=malloc(2*M*sizeof(int)); adj_w=malloc(2*M*sizeof(int));
  int *fill=malloc(N*sizeof(int)); memcpy(fill,adj_off,N*sizeof(int));
  for(int i=0;i<M;i++){ int a=ea[i],b=eb[i],w=ew[i];
    adj_to[fill[a]]=b; adj_w[fill[a]++]=w;
    adj_to[fill[b]]=a; adj_w[fill[b]++]=w; }
  free(fill);
  Wmat=calloc((size_t)N*N,sizeof(short));
  for(int i=0;i<M;i++){ Wmat[ea[i]*N+eb[i]]+=ew[i]; Wmat[eb[i]*N+ea[i]]+=ew[i]; }
  pen_tab=malloc((N+2)*sizeof(int));
  for(int s=0;s<N+2;s++){ int e=s-CAP; pen_tab[s]=e>0?e*e:0; }

  g_best=1L<<60; g_best_asg=malloc(N*sizeof(int));
  g_basin=1L<<60; g_basin_asg=malloc(N*sizeof(int));

  if(!strcmp(mode,"greedy")){
    Rep r; rep_alloc(&r); greedy(&r,60.0,0.02);
    printf("greedy %ld\n",r.cost); polish(&r); consider(&r);
    printf("BEST %ld feasible=%d\n",g_best,feasible(&r));
    write_out(g_best_asg); return 0;
  }

  double Tmin=getenv("PT_TMIN")?atof(getenv("PT_TMIN")):0.25;
  double Tmax=getenv("PT_TMAX")?atof(getenv("PT_TMAX")):(elite?1.7:1.9);
  temps=malloc(R*sizeof(double)); reps=malloc(R*sizeof(Rep)); gtabs=malloc(R*sizeof(GibbsTab));
  for(int i=0;i<R;i++){ temps[i]=Tmin*pow(Tmax/Tmin,(double)i/(R-1));
    rep_alloc(&reps[i]); gibbs_tab_init(&gtabs[i],temps[i]); }
  printf("pt3 mode=%s R=%d T=%.2f..%.2f LAM=%.1f free_frac=%.2f budget=%.0f\n",
         mode,R,Tmin,Tmax,LAM,free_frac,budget); fflush(stdout);

  if(elite){
    if(!start){ fprintf(stderr,"elite needs start file\n"); return 2; }
    FILE*g=fopen(start,"r"); if(!g){ perror("start"); return 2; }
    int *s0=malloc(N*sizeof(int));
    for(int v=0;v<N;v++) if(fscanf(g,"%d",&s0[v])!=1) s0[v]=0;
    fclose(g);
    for(int i=0;i<R;i++){
      set_rep(i,s0);
      if(i==0){ repair(&reps[i]); polish(&reps[i]); consider(&reps[i]); }
      else if(i<R-2){ kick(&reps[i], 3+i*2+rnd(8)); }
      else { greedy(&reps[i],60+rndd()*80,0.02); } // hottest: fresh basin
    }
    free(s0);
    printf("init %ld\n",g_best); fflush(stdout);
  } else { // fresh
    for(int i=0;i<R;i++){
      if(i==R-1){ for(int v=0;v<N;v++) reps[i].asg[v]=v%K;
        for(int v=N-1;v>0;v--){ int j=rnd(v+1); int t=reps[i].asg[v];
          reps[i].asg[v]=reps[i].asg[j]; reps[i].asg[j]=t; }
        rebuild(&reps[i]); }
      else greedy(&reps[i],30+rndd()*110,0.01+rndd()*0.05);
    }
    polish_replica(0);
    printf("init greedy-polish best %ld\n",g_best); fflush(stdout);
  }

  double last_inject=now_s(), last_report=0, phase_start=now_s();
  int cycle=0, phase=0; // mixed: 0 elite grind, 1 fresh basin, 2 elite grind
  while(now_s()<budget){
    cycle++;
    if(mixed && phase==0 && now_s()>=budget*0.30){
      phase=1; phase_start=now_s(); g_basin=1L<<60;
      for(int i=0;i<R;i++) greedy(&reps[i],30+rndd()*110,0.01+rndd()*0.05);
      polish_replica(0);
      printf("  PHASE fresh basin t=%.0f global=%ld basin_init=%ld\n",now_s(),g_best,g_basin);
      fflush(stdout);
    }
    if(mixed && phase==1 && now_s()>=budget*0.75){
      phase=2; phase_start=now_s();
      printf("  PHASE elite grind t=%.0f global=%ld fresh_basin_best=%ld\n",now_s(),g_best,g_basin);
      g_basin=g_best; memcpy(g_basin_asg,g_best_asg,N*sizeof(int));
      for(int i=0;i<R;i++){ set_rep(i,g_best_asg);
        if(i>0 && i<R-2) kick(&reps[i],3+i*2+rnd(8));
        else if(i>=R-2) greedy(&reps[i],60+rndd()*80,0.02); }
      fflush(stdout);
    }
    double remain=budget-now_s();
    double chunk=remain<10?remain:10;
    double pt_s=chunk*(1.0-free_frac), burst_s=chunk*free_frac;
    if(now_s()-phase_start<6 && (phase==1 || !elite)) pt_s=chunk, burst_s=0; // let fresh PT descend first
    pt_run(pt_s);
    // polish cold + any promising replica
    polish_replica(0); if(R>1) polish_replica(1);
    for(int i=2;i<R;i++) if(reps[i].pen==0 && reps[i].cost<g_basin+25) polish_replica(i);
    if(burst_s>0.4 && now_s()<budget) free_burst(burst_s<budget-now_s()?burst_s:budget-now_s());
    // elite injection / kick restart on stagnation
    if(now_s()-last_inject>=inject_s && g_basin<(1L<<59) && now_s()<budget-2){
      last_inject=now_s();
      if(reps[0].cost>g_basin+3 || reps[0].pen>0) set_rep(0,g_basin_asg);
      int mid=R/3, mid2=2*R/3;
      set_rep(mid,g_basin_asg); kick(&reps[mid],8+rnd(12));
      set_rep(mid2,g_basin_asg); kick(&reps[mid2],20+rnd(25));
      printf("  inject t=%.0f basin=%ld (cold reset, kick@%d,%d)\n",
             now_s(),g_basin,mid,mid2); fflush(stdout);
    }
    if(now_s()-last_report>=9.5 || now_s()>=budget){
      last_report=now_s();
      printf("cycle %d t=%.0f basin %ld global %ld repsE=",cycle,now_s(),g_basin,g_best);
      for(int i=0;i<R;i++) printf("%.0f%s",energy(&reps[i]),i==R-1?"":",");
      printf(" ex=%.2f props=%.1fM\n",ex_try?(double)ex_acc/ex_try:0,g_props/1e6);
      fflush(stdout);
    }
  }
  for(int i=0;i<R;i++) polish_replica(i);
  Rep chk; rep_alloc(&chk); memcpy(chk.asg,g_best_asg,N*sizeof(int)); rebuild(&chk);
  printf("BEST %ld verified %ld feasible=%d sizes=",g_best,chk.cost,feasible(&chk));
  for(int p=0;p<K;p++) printf("%d%s",chk.sz[p],p==K-1?"":",");
  printf(" R=%d ex_rate=%.3f ex_try=%ld props=%ld moves=%ld best_t=%.1f\n",
         R,ex_try?(double)ex_acc/ex_try:0,ex_try,g_props,g_moves,g_best_t);
  write_out(g_best_asg);
  return 0;
}
