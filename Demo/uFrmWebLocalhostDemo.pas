unit uFrmWebLocalhostDemo;

interface

uses
  Winapi.Windows,
  Winapi.Messages,
  Winapi.ActiveX,
  Winapi.Dwmapi,
  Winapi.WebView2,
  Winapi.EdgeUtils,
  System.SysUtils,
  System.Classes,
  System.Math,
  System.IOUtils,
  Vcl.Graphics,
  Vcl.Controls,
  Vcl.Forms,
  Vcl.Dialogs,
  Vcl.StdCtrls,
  Vcl.ExtCtrls,
  Vcl.Edge,
  uDemoWebLocalhostHtml;

type
  TFrmWebLocalhostDemo = class(TForm)
    pnlToolbar: TPanel;
    bvlToolbarBottom: TBevel;
    lblEndpointInfo: TLabel;
    btnAlignSideBySide: TButton;
    btnReloadPage: TButton;
    pnlFallback: TPanel;
    lblFallbackMessage: TLabel;
    EdgeBrowser: TEdgeBrowser;
    procedure FormCreate(Sender: TObject);
    procedure FormShow(Sender: TObject);
    procedure FormClose(Sender: TObject; var Action: TCloseAction);
    procedure FormDestroy(Sender: TObject);
    procedure EdgeBrowserCreateWebViewCompleted(Sender: TCustomEdgeBrowser; AResult: HResult);
    procedure btnAlignSideBySideClick(Sender: TObject);
    procedure btnReloadPageClick(Sender: TObject);
  private
    FReferenceForm: TForm;
    FServerPort: Word;
    FWebViewInitializing: Boolean;
    FWebViewReady: Boolean;
    FAllowDestroyClose: Boolean;
    procedure ConfigureWebView2Environment;
    procedure ConfigureVirtualHostAssets;
    procedure EnsureWebViewInitialized;
    procedure LoadLocalhostHtml;
    procedure UpdateHeaderCaption;
    class procedure GetWindowFrameMargins(AHandle: HWND; const ABounds: TRect;
      out ALeftMargin, ARightMargin, ABottomMargin: Integer); static;
  public
    procedure OpenSideBySide(AReferenceForm: TForm; AServerPort: Word; AArrangeWindows: Boolean = True);
    procedure ArrangeSideBySide(AReferenceForm: TForm);
    procedure UpdateServerPort(AServerPort: Word);
    procedure NotifyServerStateChanged;
    procedure CloseForShutdown;
  end;

implementation

{$R *.dfm}

procedure TFrmWebLocalhostDemo.FormCreate(Sender: TObject);
begin
  FServerPort := 8090;
  FWebViewInitializing := False;
  FWebViewReady := False;
  FAllowDestroyClose := False;
  ConfigureWebView2Environment;
  UpdateHeaderCaption;
end;

procedure TFrmWebLocalhostDemo.FormShow(Sender: TObject);
begin
  EnsureWebViewInitialized;
end;

procedure TFrmWebLocalhostDemo.FormClose(Sender: TObject; var Action: TCloseAction);
begin
  if FAllowDestroyClose or Application.Terminated then
    Action := caFree
  else
    Action := caHide;
end;

procedure TFrmWebLocalhostDemo.FormDestroy(Sender: TObject);
begin
  if Assigned(EdgeBrowser) and EdgeBrowser.WebViewCreated then
    EdgeBrowser.CloseWebView;
end;

procedure TFrmWebLocalhostDemo.CloseForShutdown;
begin
  FAllowDestroyClose := True;
  if Assigned(EdgeBrowser) and EdgeBrowser.WebViewCreated then
    EdgeBrowser.CloseWebView;
  Close;
end;

procedure TFrmWebLocalhostDemo.ConfigureWebView2Environment;
var
  LExeDirDll, LCacheDir: string;
begin
  LExeDirDll := IncludeTrailingPathDelimiter(ExtractFilePath(ParamStr(0))) + 'WebView2Loader.dll';
  if TFile.Exists(LExeDirDll) then
    SetWebView2Path(LExeDirDll);

  LCacheDir := TPath.Combine(TPath.GetHomePath, 'TokensTokenIntegraIADemo\WebView2Cache');
  try
    TDirectory.CreateDirectory(LCacheDir);
    EdgeBrowser.UserDataFolder := LCacheDir;
  except
    // Mantém pasta padrão caso não seja possível criar em AppData
  end;

  EdgeBrowser.AdditionalBrowserArguments :=
    '--disable-features=BlockInsecurePrivateNetworkRequests,' +
    'PrivateNetworkAccessSendPreflights,' +
    'PrivateNetworkAccessRespectPreflightResults,' +
    'LocalNetworkAccess';
end;

procedure TFrmWebLocalhostDemo.ConfigureVirtualHostAssets;
var
  LWebView3: ICoreWebView2_3;
  LAnimacaoDir: string;
begin
  if (not Assigned(EdgeBrowser)) or (not EdgeBrowser.WebViewCreated) then
    Exit;

  LAnimacaoDir := TPath.Combine(ExtractFilePath(ParamStr(0)), 'animacao');
  if not TDirectory.Exists(LAnimacaoDir) then
    Exit;

  if Supports(EdgeBrowser.DefaultInterface, ICoreWebView2_3, LWebView3) then
    LWebView3.SetVirtualHostNameToFolderMapping(
      PWideChar(LOCALHOST_ANIMACAO_HOST),
      PWideChar(LAnimacaoDir),
      COREWEBVIEW2_HOST_RESOURCE_ACCESS_KIND_ALLOW);
end;

procedure TFrmWebLocalhostDemo.EnsureWebViewInitialized;
begin
  if FWebViewReady or FWebViewInitializing then
    Exit;

  if not CheckWebView2Loaded then
  begin
    EdgeBrowser.Visible := False;
    pnlFallback.Visible := True;
    lblFallbackMessage.Caption :=
      'Não foi possível carregar o componente TEdgeBrowser (WebView2Loader.dll não encontrada).' + sLineBreak +
      'Certifique-se de que o arquivo WebView2Loader.dll (Win32/x86) esteja na mesma pasta do executável:' + sLineBreak +
      IncludeTrailingPathDelimiter(ExtractFilePath(ParamStr(0))) + 'WebView2Loader.dll';
    Exit;
  end;

  pnlFallback.Visible := False;
  EdgeBrowser.Visible := True;
  FWebViewInitializing := True;
  EdgeBrowser.CreateWebView;
end;

procedure TFrmWebLocalhostDemo.EdgeBrowserCreateWebViewCompleted(
  Sender: TCustomEdgeBrowser; AResult: HResult);
begin
  FWebViewInitializing := False;
  if Succeeded(AResult) and EdgeBrowser.WebViewCreated then
  begin
    FWebViewReady := True;
    pnlFallback.Visible := False;
    EdgeBrowser.Visible := True;
    EdgeBrowser.StatusBarEnabled := False;
    EdgeBrowser.DevToolsEnabled := True;
    LoadLocalhostHtml;
  end
  else
  begin
    FWebViewReady := False;
    EdgeBrowser.Visible := False;
    pnlFallback.Visible := True;
    lblFallbackMessage.Caption :=
      Format('Falha ao inicializar o Microsoft Edge WebView2 (HRESULT: 0x%.8x).', [Cardinal(AResult)]) + sLineBreak +
      'Verifique se o Microsoft Edge WebView2 Runtime está instalado no Windows.';
  end;
end;

procedure TFrmWebLocalhostDemo.LoadLocalhostHtml;
begin
  if not FWebViewReady then
  begin
    EnsureWebViewInitialized;
    Exit;
  end;

  ConfigureVirtualHostAssets;
  EdgeBrowser.NavigateToString(BuildLocalhostWebClientHtml(FServerPort));
end;

procedure TFrmWebLocalhostDemo.UpdateHeaderCaption;
begin
  Caption := Format('Cliente Web Localhost [127.0.0.1:%d] - TokensToken Integra IA', [FServerPort]);
  lblEndpointInfo.Caption := Format('TEdgeBrowser  ->  http://127.0.0.1:%d', [FServerPort]);
end;

procedure TFrmWebLocalhostDemo.UpdateServerPort(AServerPort: Word);
begin
  if AServerPort = 0 then
    Exit;

  FServerPort := AServerPort;
  UpdateHeaderCaption;

  if FWebViewReady and EdgeBrowser.WebViewCreated then
    EdgeBrowser.ExecuteScript(Format('if (window.setServerPort) window.setServerPort(%d);', [FServerPort]));
end;

procedure TFrmWebLocalhostDemo.NotifyServerStateChanged;
begin
  if FWebViewReady and EdgeBrowser.WebViewCreated then
    EdgeBrowser.ExecuteScript(Format('if (window.setServerPort) window.setServerPort(%d);', [FServerPort]));
end;

class procedure TFrmWebLocalhostDemo.GetWindowFrameMargins(AHandle: HWND;
  const ABounds: TRect; out ALeftMargin, ARightMargin, ABottomMargin: Integer);
var
  LExtFrame: TRect;
begin
  ALeftMargin := 0;
  ARightMargin := 0;
  ABottomMargin := 0;
  if (AHandle <> 0) and
     Succeeded(DwmGetWindowAttribute(AHandle, DWMWA_EXTENDED_FRAME_BOUNDS, @LExtFrame, SizeOf(LExtFrame))) then
  begin
    ALeftMargin := Max(0, LExtFrame.Left - ABounds.Left);
    ARightMargin := Max(0, ABounds.Right - LExtFrame.Right);
    ABottomMargin := Max(0, ABounds.Bottom - LExtFrame.Bottom);
  end;
end;

procedure TFrmWebLocalhostDemo.ArrangeSideBySide(AReferenceForm: TForm);
var
  LMonitor: TMonitor;
  LWork, LMainBounds, LWebBounds: TRect;
  LMainVisLeft, LMainVisW, LWebVisW, LTotalVisW, LStartVisX: Integer;
  LNewMainLeft, LNewWebLeft, LTargetTop: Integer;
  LMainLeftM, LMainRightM, LMainBotM: Integer;
  LWebLeftM, LWebRightM, LWebBotM: Integer;
begin
  if Assigned(AReferenceForm) then
    FReferenceForm := AReferenceForm;

  if not Assigned(FReferenceForm) then
    Exit;

  if FReferenceForm.WindowState = wsMinimized then
    FReferenceForm.WindowState := wsNormal;

  if WindowState = wsMinimized then
    WindowState := wsNormal;

  LMonitor := Screen.MonitorFromWindow(FReferenceForm.Handle);
  if LMonitor = nil then
    LMonitor := Screen.PrimaryMonitor;
  LWork := LMonitor.WorkareaRect;

  // Se a janela principal estiver maximizada, não altera o estado nem o tamanho dela;
  // apenas posiciona a janela Web visível dentro da área útil mantendo seu tamanho original.
  if FReferenceForm.WindowState = wsMaximized then
  begin
    LWebBounds := BoundsRect;
    LNewWebLeft := Max(LWork.Left, LWork.Right - (LWebBounds.Right - LWebBounds.Left) - 16);
    LTargetTop := Max(LWork.Top, LWork.Top + ((LWork.Height - (LWebBounds.Bottom - LWebBounds.Top)) div 2));
    SetWindowPos(Handle, 0, LNewWebLeft, LTargetTop, 0, 0,
      SWP_NOSIZE or SWP_NOZORDER or SWP_NOACTIVATE);
    Exit;
  end;

  LMainBounds := FReferenceForm.BoundsRect;
  LWebBounds := BoundsRect;

  GetWindowFrameMargins(FReferenceForm.Handle, LMainBounds,
    LMainLeftM, LMainRightM, LMainBotM);
  GetWindowFrameMargins(Handle, LWebBounds,
    LWebLeftM, LWebRightM, LWebBotM);

  LMainVisLeft := LMainBounds.Left + LMainLeftM;
  LMainVisW := (LMainBounds.Right - LMainBounds.Left) - LMainLeftM - LMainRightM;
  LWebVisW := (LWebBounds.Right - LWebBounds.Left) - LWebLeftM - LWebRightM;
  LTotalVisW := LMainVisW + LWebVisW;

  LTargetTop := Max(LWork.Top, LMainBounds.Top);

  // Caso já caiba à direita da posição atual da janela principal, nem move a janela principal
  if (LMainVisLeft >= LWork.Left) and ((LMainVisLeft + LTotalVisW) <= LWork.Right) then
  begin
    LNewWebLeft := (LMainVisLeft + LMainVisW) - LWebLeftM;
    SetWindowPos(Handle, 0, LNewWebLeft, LTargetTop, 0, 0,
      SWP_NOSIZE or SWP_NOZORDER or SWP_NOACTIVATE);
    Exit;
  end;

  // Caso contrário, apenas desloca X/Y para caberem lado a lado sem alterar Width/Height (SWP_NOSIZE)
  if LTotalVisW <= LWork.Width then
  begin
    LStartVisX := LWork.Left + ((LWork.Width - LTotalVisW) div 2);
    LNewMainLeft := LStartVisX - LMainLeftM;
    LNewWebLeft := (LStartVisX + LMainVisW) - LWebLeftM;
  end
  else
  begin
    LNewMainLeft := LWork.Left - LMainLeftM;
    LNewWebLeft := (LWork.Right - LWebVisW) - LWebLeftM;
  end;

  SetWindowPos(FReferenceForm.Handle, 0, LNewMainLeft, LTargetTop, 0, 0,
    SWP_NOSIZE or SWP_NOZORDER or SWP_NOACTIVATE);
  SetWindowPos(Handle, 0, LNewWebLeft, LTargetTop, 0, 0,
    SWP_NOSIZE or SWP_NOZORDER or SWP_NOACTIVATE);
end;

procedure TFrmWebLocalhostDemo.OpenSideBySide(AReferenceForm: TForm;
  AServerPort: Word; AArrangeWindows: Boolean);
var
  LWasVisible: Boolean;
begin
  FReferenceForm := AReferenceForm;
  if AServerPort > 0 then
    FServerPort := AServerPort;
  UpdateHeaderCaption;

  LWasVisible := Visible;
  if (not LWasVisible) and Assigned(AReferenceForm) and (AReferenceForm.WindowState = wsNormal) then
  begin
    Left := AReferenceForm.Left + AReferenceForm.Width;
    Top := AReferenceForm.Top;
  end;

  Show;
  if AArrangeWindows or (not LWasVisible) then
    ArrangeSideBySide(AReferenceForm);

  EnsureWebViewInitialized;
  NotifyServerStateChanged;
  BringToFront;
end;

procedure TFrmWebLocalhostDemo.btnAlignSideBySideClick(Sender: TObject);
begin
  ArrangeSideBySide(FReferenceForm);
end;

procedure TFrmWebLocalhostDemo.btnReloadPageClick(Sender: TObject);
begin
  LoadLocalhostHtml;
end;

end.
